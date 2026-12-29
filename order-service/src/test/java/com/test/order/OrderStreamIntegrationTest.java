package com.test.order;

import com.test.order.common.OrderStatus;
import com.test.order.dto.CreateOrderRequest;
import com.test.order.dto.OrderResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.domain.Range;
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
        long before = streamSize();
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

        assertThat(streamSize()).isEqualTo(before + 1);
        MapRecord<String, Object, Object> record = lastRecord();
        assertThat(record.getId().getValue()).isEqualTo(response.getBody().streamRecordId());
        assertThat(record.getValue().get("orderId")).isEqualTo(response.getBody().orderId());
        assertThat(record.getValue().get("eventType")).isEqualTo("ORDER_CREATED");
        assertThat(String.valueOf(record.getValue().get("payload")))
                .contains("\"customerId\":\"customer-42\"")
                .contains("\"itemIds\":[\"item-1\",\"item-2\"]");
    }

    @Test
    void shouldCreateMultipleOrdersInSingleRequest() {
        long before = streamSize();
        List<CreateOrderRequest> requests = List.of(
                new CreateOrderRequest(
                        "FoeTote007",
                        List.of("Black Label", "Black Label", "Smooth"),
                        new BigDecimal("500.00")
                ),
                new CreateOrderRequest(
                        "FoeTote008",
                        List.of("Black Label", "Smooth"),
                        new BigDecimal("300.00")
                )
        );

        ResponseEntity<OrderResponse[]> response = restClient.post()
                .uri("/api/v1/orders/batch")
                .body(requests)
                .retrieve()
                .toEntity(OrderResponse[].class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody()).hasSize(2);
        assertThat(response.getBody()[0].orderId()).isNotBlank()
                .isNotEqualTo(response.getBody()[1].orderId());
        assertThat(response.getBody()).allSatisfy(order -> {
            assertThat(order.status()).isEqualTo(OrderStatus.PENDING);
            assertThat(order.streamRecordId()).isNotBlank();
        });
        assertThat(response.getBody()[0].itemIds()).containsExactly("Black Label", "Black Label", "Smooth");
        assertThat(streamSize()).isEqualTo(before + 2);
    }

    @Test
    void shouldRejectEmptyBatch() {
        ResponseEntity<String> response = restClient.post()
                .uri("/api/v1/orders/batch")
                .body(List.of())
                .retrieve()
                .onStatus(HttpStatusCode::isError, (req, res) -> {})
                .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void shouldRejectInvalidOrderInBatch() {
        List<CreateOrderRequest> requests = List.of(
                new CreateOrderRequest(
                        "",
                        List.of("item-1"),
                        new BigDecimal("10.00")
                )
        );

        ResponseEntity<String> response = restClient.post()
                .uri("/api/v1/orders/batch")
                .body(requests)
                .retrieve()
                .onStatus(HttpStatusCode::isError, (req, res) -> {})
                .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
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

    private long streamSize() {
        Long size = redisTemplate.opsForStream().size("orders:events");
        return size == null ? 0L : size;
    }

    private MapRecord<String, Object, Object> lastRecord() {
        List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream()
                .range("orders:events", Range.unbounded());
        assertThat(records).isNotEmpty();
        return records.get(records.size() - 1);
    }
}
