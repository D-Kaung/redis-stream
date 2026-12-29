package com.test.redis.stream.consumer;

import com.test.redis.stream.event.OrderEvent;
import com.test.redis.stream.properties.StreamProp;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.stream.StreamListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class NotificationConsumer implements StreamListener<String, MapRecord<String, String, String>> {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final StreamProp props;

    public NotificationConsumer(StringRedisTemplate redisTemplate,
                                ObjectMapper objectMapper,
                                StreamProp props) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.props = props;
    }

    @Override
    public void onMessage(MapRecord<String, String, String> message) {
        String orderId = message.getValue().get("orderId");
        String payload = message.getValue().get("payload");

        log.debug("[notification-group] Received message: id={} orderId={}", message.getId(), orderId);

        try {
            OrderEvent event = objectMapper.readValue(payload, OrderEvent.class);
            sendOrderConfirmationNotification(event);
        } catch (Exception e) {
            log.error("[notification-group] Failed to process message: id={} orderId={} error={}",
                    message.getId(), orderId, e.getMessage());
        } finally {
            acknowledge(message);
        }
    }

    private void sendOrderConfirmationNotification(OrderEvent event) {
        log.info("[notification-group] Sending order confirmation: orderId={} customerId={} amount={}",
                event.orderId(), event.customerId(), event.totalAmount());
    }

    private void acknowledge(MapRecord<String, String, String> message) {
        redisTemplate.opsForStream().acknowledge(props.notificationGroup(), message);
        log.debug("[notification-group] ACK: id={}", message.getId());
    }
}
