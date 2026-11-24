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
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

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

    public JobEventsService(
            @Qualifier("kafkaProperties") Map<String, Object> kafkaProperties, @Value("${kafka.topic}") String topic) {
        this.kafkaProperties = kafkaProperties;
        this.topic = topic;
    }

    public Flux<io.atleon.demo.graphql.api.JobEvent> get(JobEventsInput input) {
        // Create client ID and (optionally) time-based seeking listener for this subscription
        String clientId = "subscription-" + UUID.randomUUID();
        ConsumerListener consumerListener = Optional.ofNullable(input.getConsumeFromTimestamp())
                .map(it -> ConsumerListener.seekToTimestampOnce(Instant.parse(it)))
                .orElseGet(ConsumerListener::seekToEndOnce);

        // Create subscription-specific reception options
        KafkaReceiverOptions<String, JobEvent> receiverOptions = KafkaReceiverOptions.<String, JobEvent>newBuilder()
                .consumerProperties(kafkaProperties)
                .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, clientId)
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
                .concatMap(Function.identity())
                .map(it -> toGraphQl(it.value()));
    }

    private static io.atleon.demo.graphql.api.JobEvent toGraphQl(JobEvent event) {
        return new io.atleon.demo.graphql.api.JobEvent(
                event.getEventId(),
                event.getOccurredAt().toString(),
                JobEventType.valueOf(event.getType().name()),
                toGraphQl(event.getJob()));
    }

    private static io.atleon.demo.graphql.api.Employer toGraphQl(Employer employer) {
        return new io.atleon.demo.graphql.api.Employer(employer.getId(), employer.getName());
    }

    private static io.atleon.demo.graphql.api.Job toGraphQl(Job job) {
        return new io.atleon.demo.graphql.api.Job(job.getId(), job.getTitle(), toGraphQl(job.getEmployer()));
    }
}
