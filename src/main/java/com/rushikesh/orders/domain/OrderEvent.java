package com.rushikesh.orders.domain;

import java.math.BigDecimal;
import java.time.Instant;

/** Event published to Kafka when an order is created. */
public record OrderEvent(
        String orderId,
        String customerId,
        String productId,
        int quantity,
        BigDecimal amount,
        Instant createdAt) {
}
