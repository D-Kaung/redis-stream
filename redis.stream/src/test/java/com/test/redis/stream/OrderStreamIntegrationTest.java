package com.test.redis.stream;

import com.test.redis.stream.common.OrderStatus;
import com.test.redis.stream.dto.CreateOrderRequest;
import com.test.redis.stream.dto.OrderResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class OrderStreamIntegrationTest {

    @Container
    @ServiceConnection
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
            .withExposedPorts(6379);

    @LocalServerPort
    int port;

    private RestClient restClient;

    @Autowired
    StringRedisTemplate redisTemplate;

    @BeforeEach
    void setUp() {
        restClient = RestClient.builder()
                .baseUrl("http://localhost:" + port)
                .build();
    }

    @Test
    void shouldPublishOrderEventToStream() {
        CreateOrderRequest request = new CreateOrderRequest(
                "customer-42",
                List.of("item-1", "item-2"),
                new BigDecimal("149.99")
        );

        ResponseEntity<OrderResponse> response = restClient.post()
                .uri("/api/v1/orders")
                .body(request)
                .retrieve()
                .toEntity(OrderResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().orderId()).isNotBlank();
        assertThat(response.getBody().status()).isEqualTo(OrderStatus.PENDING);
        assertThat(response.getBody().streamRecordId()).isNotBlank();
    }

    @Test
    void shouldHaveMessagesInStreamAndConsumersAcknowledge() throws InterruptedException {
        CreateOrderRequest request = new CreateOrderRequest(
                "customer-99",
                List.of("item-A"),
                new BigDecimal("29.99")
        );

        restClient.post()
                .uri("/api/v1/orders")
                .body(request)
                .retrieve()
                .toBodilessEntity();

        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            Long streamLen = redisTemplate.opsForStream().size("orders:events");
            Long pendingInventory = redisTemplate.opsForStream()
                    .pending("orders:events", "inventory-group").getTotalPendingMessages();
            Long pendingNotification = redisTemplate.opsForStream()
                    .pending("orders:events", "notification-group").getTotalPendingMessages();
            if (streamLen != null && streamLen > 0 && pendingInventory != null
                    && pendingNotification != null && pendingInventory == 0 && pendingNotification == 0) {
                return;
            }
            Thread.sleep(100);
        }

        Long streamLen = redisTemplate.opsForStream().size("orders:events");
        assertThat(streamLen).isGreaterThan(0);
        assertThat(redisTemplate.opsForStream()
                .pending("orders:events", "inventory-group").getTotalPendingMessages()).isZero();
        assertThat(redisTemplate.opsForStream()
                .pending("orders:events", "notification-group").getTotalPendingMessages()).isZero();
    }

    @Test
    void shouldRejectInvalidOrderRequest() {
        CreateOrderRequest invalid = new CreateOrderRequest(
                "",
                List.of(),
                BigDecimal.ZERO
        );

        ResponseEntity<String> response = restClient.post()
                .uri("/api/v1/orders")
                .body(invalid)
                .retrieve()
                .onStatus(HttpStatusCode::isError, (req, res) -> {})
                .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }
}
