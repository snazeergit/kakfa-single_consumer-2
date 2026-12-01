package com.booking.kafkaorders;

import com.booking.kafkaorders.api.CreateOrderRequest;
import com.booking.kafkaorders.event.OrderEvent;
import com.booking.kafkaorders.messaging.OrderProducer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = KafkaOrdersApplication.class)
@Testcontainers
class KafkaOrdersTestcontainersIntegrationTest {

    @Container
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.1");

    @Autowired
    private OrderProducer producer;

    @DynamicPropertySource
    static void configureKafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Test
    void publishesOrderEventToContainerizedKafka() {
        String orderId = UUID.randomUUID().toString();
        CreateOrderRequest request = new CreateOrderRequest("Sample Item", 5);
        OrderEvent event = new OrderEvent(orderId, request.item(), request.quantity(), Instant.now());

        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (Consumer<String, String> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(Set.of("orders_topic"));
            consumer.poll(Duration.ofSeconds(1)); // Join the group before publishing.

            producer.publish(event);

            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            boolean received = false;
            while (!received && System.nanoTime() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> record : records.records("orders_topic")) {
                    if (orderId.equals(record.key())) {
                        received = true;
                        break;
                    }
                }
            }

            assertTrue(received, "Expected the order event to be written to Kafka");
        }
    }
}
