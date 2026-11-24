package io.atleon.demo.server.stream;

import io.atleon.demo.avro.JobEvent;
import io.atleon.demo.server.service.DemoData;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderOptions;
import io.atleon.kafka.KafkaSenderRecord;
import io.atleon.spring.AutoConfigureStream;
import io.atleon.spring.SpringAloStream;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationContext;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.Map;

/**
 * For demo purposes, this stream periodically produces records to Kafka which can be subscribed to
 * via GraphQL.
 */
@AutoConfigureStream
public class JobEventGenerationStream extends SpringAloStream {

    private static final Logger LOGGER = LoggerFactory.getLogger(JobEventGenerationStream.class);

    private final Map<String, Object> kafkaProperties;

    @SuppressWarnings("unchecked") // Spring looks up the named Map bean by its raw class
    public JobEventGenerationStream(ApplicationContext context) {
        super(context);
        this.kafkaProperties = context.getBean("kafkaProperties", Map.class);
    }

    @Override
    protected Disposable startDisposable() {
        Duration interval = getStreamProperty("interval", Duration.class).orElseThrow();
        String topic = getRequiredProperty("kafka.topic");
        KafkaSender<String, JobEvent> sender = buildKafkaSender();

        return Flux.interval(interval)
                .map(it -> KafkaSenderRecord.create(DemoData.jobEventProducerRecord(topic, it), it))
                .transform(sender::send)
                .doOnNext(it -> LOGGER.info("Sent record result: {}", it))
                .doFinally(__ -> sender.close())
                .subscribe();
    }

    private KafkaSender<String, JobEvent> buildKafkaSender() {
        KafkaSenderOptions<String, JobEvent> senderOptions = KafkaSenderOptions.<String, JobEvent>newBuilder()
                .producerProperties(kafkaProperties)
                .producerProperty(ProducerConfig.CLIENT_ID_CONFIG, name())
                .producerProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                .producerProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class)
                .build();
        return KafkaSender.create(senderOptions);
    }
}
