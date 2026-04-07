package com.example.demo;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class DemoApplicationTests {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ConsumerFactory<String, String> consumerFactory;

    @Test
    void testKafkaStreams() throws Exception {
        // Send a message
        kafkaTemplate.send(KafkaStreamsConfig.INPUT_TOPIC, "my-key", "hello testcontainers").get();

        // Read the result
        Consumer<String, String> consumer = consumerFactory.createConsumer("test-group", "test-client");
        consumer.subscribe(Collections.singletonList(KafkaStreamsConfig.OUTPUT_TOPIC));

        boolean found = false;
        long timeout = System.currentTimeMillis() + 15000;
        
        while (System.currentTimeMillis() < timeout && !found) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> record : records) {
                if ("HELLO TESTCONTAINERS".equals(record.value()) && "my-key".equals(record.key())) {
                    found = true;
                    break;
                }
            }
        }
        
        consumer.close();
        assertThat(found).isTrue();
    }

}
