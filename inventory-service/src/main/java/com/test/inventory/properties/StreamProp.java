package com.test.inventory.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.streams.orders")
public record StreamProp(
        String streamKey,
        String dlqKey,
        long maxLen,
        String inventoryGroup,
        String inventoryConsumer,
        long claimMinIdleMs
) {}
