package io.atleon.demo.server.service;

import io.atleon.demo.avro.Employer;
import io.atleon.demo.avro.Job;
import io.atleon.demo.avro.JobEvent;
import io.atleon.demo.graphql.api.JobEventType;
import io.atleon.demo.graphql.api.JobEventsInput;
import io.atleon.kafka.ConsumerListener;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

@Service
public class JobEventsService {

    private final Map<String, Object> kafkaProperties;

    private final String topic;

    private final Flux<ConsumerRecord<String, JobEvent>> sharedJobEvents;

    public JobEventsService(
            @Qualifier("kafkaProperties") Map<String, Object> kafkaProperties,
            @Value("${kafka.topic}") String topic,
            @Value("${job.events.shared.retention:PT1H}") Retention sharedRetention) {
        this.kafkaProperties = kafkaProperties;
        this.topic = topic;
        this.sharedJobEvents = Flux.defer(() -> receiveFrom("shared", sharedRetention.duration()))
                .replay(sharedRetention.capacity(), sharedRetention.duration())
                .refCount(1, Duration.ofMinutes(1))
                .onBackpressureBuffer(sharedRetention.capacityPlus(1)); // Slow subscribers error
    }

    public Flux<io.atleon.demo.graphql.api.JobEvent> getShared(JobEventsInput input) {
        Instant now = Instant.now();
        long consumeFromTimestamp = Optional.ofNullable(input.getConsumeFromTimestamp())
                .map(Instant::parse)
                .filter(now::isAfter)
                .orElse(now)
                .toEpochMilli();
        return sharedJobEvents
                .filter(it -> it.timestamp() >= consumeFromTimestamp)
                .map(it -> toGraphQL(it.value()));
    }

    public Flux<io.atleon.demo.graphql.api.JobEvent> getDedicated(JobEventsInput input) {
        ConsumerListener consumerListener = Optional.ofNullable(input.getConsumeFromTimestamp())
                .map(it -> ConsumerListener.seekToTimestampOnce(Instant.parse(it)))
                .orElseGet(ConsumerListener::seekToEndOnce);
        return receive("dedicated", consumerListener).map(it -> toGraphQL(it.value()));
    }

    private Flux<ConsumerRecord<String, JobEvent>> receiveFrom(String clientIdPrefix, Duration rewind) {
        Instant consumeFromTimestamp = Instant.now().minus(rewind);
        return receive(clientIdPrefix, ConsumerListener.seekToTimestampOnce(consumeFromTimestamp));
    }

    private Flux<ConsumerRecord<String, JobEvent>> receive(String clientIdPrefix, ConsumerListener consumerListener) {
        // Create subscription-specific reception options
        KafkaReceiverOptions<String, JobEvent> receiverOptions = KafkaReceiverOptions.<String, JobEvent>newBuilder()
                .consumerProperties(kafkaProperties)
                .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, clientIdPrefix + "-" + UUID.randomUUID())
                .consumerProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
                .consumerProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class)
                .consumerProperty(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true)
                .consumerProperty(KafkaAvroDeserializerConfig.AVRO_USE_LOGICAL_TYPE_CONVERTERS_CONFIG, true)
                .consumerListener(consumerListener)
                .commitlessOffsetTracking()
                .build();

        // Receive from all partitions with auto-acknowledgement, mapped to GraphQL schema
        return KafkaReceiver.create(receiverOptions)
                .receiveAutoAckWithoutBalance(List.of(topic))
                .concatMap(Function.identity());
    }

    private static io.atleon.demo.graphql.api.JobEvent toGraphQL(JobEvent event) {
        return new io.atleon.demo.graphql.api.JobEvent(
                event.getEventId(),
                event.getOccurredAt().toString(),
                JobEventType.valueOf(event.getType().name()),
                toGraphQL(event.getJob()));
    }

    private static io.atleon.demo.graphql.api.Job toGraphQL(Job job) {
        return new io.atleon.demo.graphql.api.Job(job.getId(), job.getTitle(), toGraphQL(job.getEmployer()));
    }

    private static io.atleon.demo.graphql.api.Employer toGraphQL(Employer employer) {
        return new io.atleon.demo.graphql.api.Employer(employer.getId(), employer.getName());
    }
}
