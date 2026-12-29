package com.test.gateway;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GatewayRoutingTest {

    private static HttpServer upstream;
    private static final AtomicReference<String> lastRequestBody = new AtomicReference<>();

    @DynamicPropertySource
    static void upstreamProperties(DynamicPropertyRegistry registry) throws IOException {
        if (upstream == null) {
            upstream = HttpServer.create(new InetSocketAddress(0), 0);
            upstream.createContext("/api/v1/orders/batch", exchange -> {
                lastRequestBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                byte[] response = "[{\"orderId\":\"order-1\"}]".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(202, response.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(response);
                }
            });
            upstream.start();
        }
        registry.add("ORDER_SERVICE_URI", () -> "http://localhost:" + upstream.getAddress().getPort());
    }

    @AfterAll
    static void stopUpstream() {
        if (upstream != null) {
            upstream.stop(0);
        }
    }

    @LocalServerPort
    int port;

    @Test
    void shouldRouteOrderRequestsToOrderService() {
        RestClient client = RestClient.builder()
                .baseUrl("http://localhost:" + port)
                .build();

        ResponseEntity<String> response = client.post()
                .uri("/api/v1/orders/batch")
                .contentType(MediaType.APPLICATION_JSON)
                .body("[{\"customerId\":\"customer-1\",\"itemIds\":[\"item-1\"],\"totalAmount\":10.00}]")
                .retrieve()
                .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody()).contains("order-1");
        assertThat(lastRequestBody.get()).contains("\"customerId\":\"customer-1\"");
    }
}
