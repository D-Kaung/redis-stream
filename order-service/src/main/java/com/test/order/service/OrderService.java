package com.test.order.service;

import com.test.order.common.OrderStatus;
import com.test.order.dto.CreateOrderRequest;
import com.test.order.dto.OrderResponse;
import com.test.order.event.OrderEvent;
import com.test.order.producer.OrderEventProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderEventProducer producer;

    public OrderService(OrderEventProducer producer) {
        this.producer = producer;
    }

    public OrderResponse createOrder(CreateOrderRequest request) {
        String orderId = UUID.randomUUID().toString();

        OrderEvent event = OrderEvent.of(
                orderId,
                request.customerId(),
                request.itemIds(),
                request.totalAmount()
        );

        RecordId recordId = producer.publish(event);

        log.info("Order created and published: orderId={} recordId={}", orderId, recordId);

        return new OrderResponse(
                orderId,
                request.customerId(),
                request.itemIds(),
                request.totalAmount(),
                OrderStatus.PENDING,
                recordId.getValue(),
                Instant.now()
        );
    }

    public List<OrderResponse> createOrders(List<CreateOrderRequest> requests) {
        return requests.stream()
                .map(this::createOrder)
                .toList();
    }
}
