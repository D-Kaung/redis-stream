package com.test.inventory;

import com.test.inventory.event.OrderEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamInfo;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class InventoryConsumerIntegrationTest {

    @Container
    @ServiceConnection
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
            .withExposedPorts(6379);

    @Autowired
    StringRedisTemplate redisTemplate;

    @Autowired
    ObjectMapper objectMapper;

    @Test
    void shouldConsumeAndAcknowledgeOrderEvent() throws InterruptedException {
        OrderEvent event = OrderEvent.of(
                "order-inv-1",
                "customer-1",
                List.of("item-1", "item-2"),
                new BigDecimal("42.50")
        );

        MapRecord<String, String, String> record = StreamRecords.string(Map.of(
                "eventId", event.eventId(),
                "orderId", event.orderId(),
                "eventType", "ORDER_CREATED",
                "payload", objectMapper.writeValueAsString(event),
                "retryCount", "0"
        )).withStreamKey("orders:events");

        RecordId recordId = redisTemplate.opsForStream().add(record);

        long deadline = System.currentTimeMillis() + 5000;
        boolean processed = false;
        while (System.currentTimeMillis() < deadline) {
            Optional<StreamInfo.XInfoGroup> group = redisTemplate.opsForStream()
                    .groups("orders:events").stream()
                    .filter(g -> g.groupName().equals("inventory-group"))
                    .findFirst();
            if (group.isPresent()
                    && recordId.getValue().equals(group.get().lastDeliveredId())
                    && group.get().pendingCount() != null
                    && group.get().pendingCount() == 0) {
                processed = true;
                break;
            }
            Thread.sleep(100);
        }

        assertThat(processed)
                .as("inventory-group should deliver and acknowledge the record")
                .isTrue();
        assertThat(redisTemplate.opsForStream()
                .pending("orders:events", "inventory-group").getTotalPendingMessages()).isZero();
        assertThat(redisTemplate.opsForStream().size("orders:dlq")).isZero();
    }
}
