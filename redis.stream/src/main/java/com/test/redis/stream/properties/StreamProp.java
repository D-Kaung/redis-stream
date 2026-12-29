package com.test.redis.stream.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.streams.orders")
public record StreamProp(
        String streamKey,
        String dlqKey,
        long maxLen,
        String inventoryConsumer,
        String notificationConsumer,
        String inventoryGroup,
        String notificationGroup,
        long claimMinIdleMs
) {}
