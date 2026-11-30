package io.atleon.demo.server;

import io.atleon.demo.avro.JobEvent;
import io.atleon.demo.server.service.DemoData;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderOptions;
import io.atleon.kafka.KafkaSenderRecord;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.support.TestPropertySourceUtils;

import javax.management.ObjectName;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ContextConfiguration(initializers = IntegrationTest.Initializer.class)
class IntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @LocalServerPort
    private int applicationPort;

    @Autowired
    @Qualifier("kafkaProperties")
    private Map<String, Object> kafkaProperties;

    @Value("${kafka.topic}")
    private String topic;

    private KafkaSender<String, JobEvent> kafkaSender;

    @BeforeEach
    public void setup() {
        KafkaSenderOptions<String, JobEvent> senderOptions = KafkaSenderOptions.<String, JobEvent>newBuilder()
                .producerProperties(kafkaProperties)
                .producerProperty(ProducerConfig.CLIENT_ID_CONFIG, "integration-test")
                .producerProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                .producerProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class)
                .build();
        this.kafkaSender = KafkaSender.create(senderOptions);
    }

    @AfterEach
    public void teardown() {
        kafkaSender.close();
    }

    @Test
    public void jobEventsSharedSubscription_givenEventProduced_expectsSharedEvent() throws Exception {
        var producerRecord = DemoData.jobEventProducerRecord(topic, 0);
        var recordMetadata = kafkaSender
                .send(KafkaSenderRecord.create(producerRecord, null))
                .mapNotNull(it -> it.recordMetadata().orElseThrow())
                .block(TIMEOUT);
        var recordInstant = Instant.ofEpochMilli(recordMetadata.timestamp());
        assertSubscriptionConsumerCount("shared", 0);

        try (var socket = newGraphQLWebSocket()) {
            var query = """
                subscription JobEvents($input: JobEventsInput!) {
                  jobEventsShared(input: $input) {
                    eventId
                    occurredAt
                    type
                    job {
                      id
                      title
                      employer {
                        id
                        name
                      }
                    }
                  }
                }
                """;

            socket.subscribe("jobs-1", query, Map.of("consumeFromTimestamp", recordInstant.toString()));
            var message1 = socket.receiveNextMessageAsJsonNode();
            assertEquals("next", message1.path("type").asText());
            assertEquals("jobs-1", message1.path("id").asText());
            assertFalse(message1.path("payload").has("errors"));

            socket.subscribe("jobs-2", query, Map.of("consumeFromTimestamp", recordInstant.toString()));
            var message2 = socket.receiveNextMessageAsJsonNode();
            assertEquals("next", message2.path("type").asText());
            assertEquals("jobs-2", message2.path("id").asText());
            assertFalse(message2.path("payload").has("errors"));

            socket.complete("jobs-1");
            socket.complete("jobs-2");
            assertSubscriptionConsumerCount("shared", 1);
        }
    }

    @Test
    public void jobEventsDedicatedSubscription_givenEventProduced_expectsDedicatedEvent() throws Exception {
        var producerRecord = DemoData.jobEventProducerRecord(topic, 0);
        var recordMetadata = kafkaSender
                .send(KafkaSenderRecord.create(producerRecord, null))
                .mapNotNull(it -> it.recordMetadata().orElseThrow())
                .block(TIMEOUT);
        var recordInstant = Instant.ofEpochMilli(recordMetadata.timestamp());
        assertSubscriptionConsumerCount("dedicated", 0);

        try (var socket = newGraphQLWebSocket()) {
            var query = """
                subscription JobEvents($input: JobEventsInput!) {
                  jobEventsDedicated(input: $input) {
                    eventId
                    occurredAt
                    type
                    job {
                      id
                      title
                      employer {
                        id
                        name
                      }
                    }
                  }
                }
                """;
            socket.subscribe("jobs", query, Map.of("consumeFromTimestamp", recordInstant.toString()));
            assertSubscriptionConsumerCount("dedicated", 1);

            var message = socket.receiveNextMessageAsJsonNode();
            assertEquals("next", message.path("type").asText());
            assertEquals("jobs", message.path("id").asText());
            assertFalse(message.path("payload").has("errors"));

            var jobEvent = message.at("/payload/data/jobEventsDedicated");
            assertEquals(
                    producerRecord.value().getEventId(),
                    jobEvent.path("eventId").asText());
            assertEquals(
                    producerRecord.value().getOccurredAt().toString(),
                    jobEvent.path("occurredAt").asText());
            assertEquals(
                    producerRecord.value().getType().name(),
                    jobEvent.path("type").asText());
            assertEquals(
                    producerRecord.value().getJob().getId(),
                    jobEvent.at("/job/id").asText());
            assertEquals(
                    producerRecord.value().getJob().getTitle(),
                    jobEvent.at("/job/title").asText());
            assertEquals(
                    producerRecord.value().getJob().getEmployer().getId(),
                    jobEvent.at("/job/employer/id").asText());
            assertEquals(
                    producerRecord.value().getJob().getEmployer().getName(),
                    jobEvent.at("/job/employer/name").asText());

            socket.complete("jobs");
            assertSubscriptionConsumerCount("dedicated", 0);
        }
    }

    @Test
    public void employersQuery_givenAvailableEmployers_expectsReceivedEmployers() throws Exception {
        var expectedEmployers = DemoData.graphQLEmployers();

        try (var socket = newGraphQLWebSocket()) {
            var query = """
                query Employers {
                  employers {
                    id
                    name
                  }
                }
                """;
            socket.subscribe("employers", query, Map.of());

            var message = socket.receiveNextMessageAsJsonNode();
            assertEquals("next", message.path("type").asText());
            assertEquals("employers", message.path("id").asText());
            assertFalse(message.path("payload").has("errors"));

            var employers = message.at("/payload/data/employers");
            assertEquals(expectedEmployers.size(), employers.size());
            for (int i = 0; i < expectedEmployers.size(); i++) {
                assertEquals(
                        expectedEmployers.get(i).getId(),
                        employers.get(i).path("id").asText());
                assertEquals(
                        expectedEmployers.get(i).getName(),
                        employers.get(i).path("name").asText());
            }

            var completion = socket.receiveNextMessageAsJsonNode();
            assertEquals("complete", completion.path("type").asText());
            assertEquals("employers", completion.path("id").asText());
        }
    }

    private GraphQLWebSocket newGraphQLWebSocket() throws Exception {
        return new GraphQLWebSocket("ws://localhost:" + applicationPort + "/graphql");
    }

    private static void assertSubscriptionConsumerCount(String clientIdPrefix, int expectedCount) throws Exception {
        var subscriptionConsumers = new ObjectName("kafka.consumer:type=app-info,id=" + clientIdPrefix + "*");
        await().atMost(TIMEOUT).untilAsserted(() -> assertEquals(expectedCount, countMBeans(subscriptionConsumers)));
    }

    private static int countMBeans(ObjectName subscriptionConsumers) {
        return ManagementFactory.getPlatformMBeanServer()
                .queryNames(subscriptionConsumers, null)
                .size();
    }

    public static class Initializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext applicationContext) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(
                    applicationContext, "stream.job.event.generation.autostart=DISABLED");
        }
    }
}
