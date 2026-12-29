package com.test.notification.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.streams.orders")
public record StreamProp(
        String streamKey,
        String notificationGroup,
        String notificationConsumer
) {}
