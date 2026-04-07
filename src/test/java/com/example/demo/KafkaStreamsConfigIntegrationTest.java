package com.example.demo;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.streams.KafkaStreams;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import java.time.Duration;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaStreamsConfigIntegrationTest {

    // ── Testcontainer ──────────────────────────────────────────────────────────
    @Container
    static final KafkaContainer kafka =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    /**
     * Inject the container's dynamic bootstrap address into Spring's environment
     * BEFORE the application context starts.
     */
    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        // Give each test run a unique app-id to avoid state store conflicts
        registry.add("spring.kafka.streams.application-id",
                () -> "test-word-count-" + UUID.randomUUID());
    }

    // ── Injected beans ─────────────────────────────────────────────────────────
    @Autowired
    private StreamsBuilderFactoryBean streamsBuilderFactoryBean;

    // ── Helpers ────────────────────────────────────────────────────────────────
    private Producer<String, String> producer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new KafkaProducer<>(props);
    }

    private Consumer<String, String> consumer(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,  kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG,           groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,  "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(WordCountTopology.OUTPUT_TOPIC));
        return consumer;
    }

    // ── Tests ──────────────────────────────────────────────────────────────────

    @Test
    @Order(1)
    void streamsBuilderFactoryBean_shouldBeRunning() {
        assertThat(streamsBuilderFactoryBean).isNotNull();
        assertThat(streamsBuilderFactoryBean.isRunning()).isTrue();
    }

    @Test
    @Order(2)
    void streamsConfig_shouldContainExpectedProperties() {
        // Reach into the factory bean and verify the resolved StreamsConfig
        var kafkaStreams = streamsBuilderFactoryBean.getKafkaStreams();
        assertThat(kafkaStreams).isNotNull();

        // Verify the underlying config map via the factory bean's config
        Map<String, Object> config = streamsBuilderFactoryBean
                .getStreamsConfiguration()
                .entrySet().stream()
                .collect(java.util.stream.Collectors.toMap(
                        e -> e.getKey().toString(),
                        Map.Entry::getValue
                ));

        assertThat(config)
                .containsKey(StreamsConfig.APPLICATION_ID_CONFIG)
                .containsKey(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG)
                .containsEntry(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 2);
    }

    @Test
    @Order(3)
    void wordCountTopology_shouldCountWordsCorrectly() throws Exception {

        // ── 1. Wait for Kafka Streams to reach RUNNING state ──────────────────
        waitForStreamsToBeRunning(streamsBuilderFactoryBean, Duration.ofSeconds(30));

        // ── 2. Create topics explicitly before producing ───────────────────────
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {

            List<NewTopic> topics = List.of(
                    new NewTopic(WordCountTopology.INPUT_TOPIC,  1, (short) 1),
                    new NewTopic(WordCountTopology.OUTPUT_TOPIC, 1, (short) 1)
            );
            // CreateTopics is idempotent — won't fail if topics already exist
            admin.createTopics(topics).all().get(10, TimeUnit.SECONDS);
        }

        // ── 3. Subscribe consumer BEFORE producing so it catches all offsets ──
        Map<String, String> results = new HashMap<>();
        try (Consumer<String, String> c = consumer("test-group-" + UUID.randomUUID())) {

            // Force partition assignment immediately
            c.poll(Duration.ofMillis(100));

            // ── 4. Produce after consumer is already subscribed ───────────────
            try (Producer<String, String> p = producer()) {
                p.send(new ProducerRecord<>(
                        WordCountTopology.INPUT_TOPIC, "key1", "hello world hello")).get();
                p.flush();
            }

            // ── 5. Poll in a loop — drain all changelog events ────────────────
            long deadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = c.poll(Duration.ofMillis(500));
                records.forEach(r -> results.put(r.key(), r.value()));

                // Stop early once we have all expected keys with final values
                if ("2".equals(results.get("hello")) && results.containsKey("world")) {
                    break;
                }
            }
        }

        assertThat(results)
                .containsEntry("hello", "2")
                .containsEntry("world",  "1");
    }

    // ── Helper: block until KafkaStreams reaches RUNNING ──────────────────────────
    private void waitForStreamsToBeRunning(StreamsBuilderFactoryBean factoryBean,
                                           Duration timeout) throws Exception {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            var ks = factoryBean.getKafkaStreams();
            if (ks != null) {
                var state = ks.state();
                if (state == KafkaStreams.State.RUNNING) return;
                if (state == KafkaStreams.State.ERROR)
                    throw new IllegalStateException("KafkaStreams entered ERROR state");
            }
            Thread.sleep(200);
        }
        throw new TimeoutException("KafkaStreams did not reach RUNNING within " + timeout);
    }
}
