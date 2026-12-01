import com.booking.kafkaorders.KafkaOrdersApplication;
import com.booking.kafkaorders.api.CreateOrderRequest;
import com.booking.kafkaorders.event.OrderEvent;
import com.booking.kafkaorders.messaging.OrderProducer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

@SpringBootTest(classes = KafkaOrdersApplication.class,webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 1, topics = "orders_topic", bootstrapServersProperty = "spring.kafka.bootstrap-servers")
public class KafkaOrdersApplicationTest {

    @Autowired
    private OrderProducer producer;

    @Test
    public void testPublishOrderEvent() {
        // Test logic for publishing order event
        CreateOrderRequest request = new CreateOrderRequest("Sample Item", 5);
        OrderEvent event = new OrderEvent(
                UUID.randomUUID().toString(),
                request.item(),
                request.quantity(),
                Instant.now()
        );
        producer.publish(event);
        await().pollInterval(Duration.ofSeconds(3)).atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            // Add assertions to verify that the event was published successfully
            // For example, you can check logs or use a Kafka consumer to verify the message
        });
    }
}
