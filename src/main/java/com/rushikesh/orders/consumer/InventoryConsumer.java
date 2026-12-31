package com.rushikesh.orders.consumer;

import com.rushikesh.orders.domain.OrderEvent;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Inventory side of the flow: consumes order events and reserves stock.
 * Stock is in-memory for this demo; a real service would use a database
 * and publish an InventoryReserved / InventoryRejected event.
 */
@Component
public class InventoryConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryConsumer.class);

    private final Map<String, AtomicInteger> stock = new ConcurrentHashMap<>();

    public InventoryConsumer() {
        stock.put("laptop", new AtomicInteger(10));
        stock.put("phone", new AtomicInteger(25));
        stock.put("headphones", new AtomicInteger(50));
    }

    @KafkaListener(topics = "${app.kafka.order-topic}", groupId = "inventory-service")
    public void onOrderCreated(OrderEvent event) {
        boolean reserved = reserve(event.productId(), event.quantity());
        log.info("Order {} product {} quantity {} -> {}",
                event.orderId(), event.productId(), event.quantity(),
                reserved ? "RESERVED" : "REJECTED (insufficient stock)");
    }

    /** Atomically reserves stock; returns false if not enough is available. */
    public boolean reserve(String productId, int quantity) {
        AtomicInteger available = stock.get(productId);
        if (available == null || quantity <= 0) {
            return false;
        }
        while (true) {
            int current = available.get();
            if (current < quantity) {
                return false;
            }
            if (available.compareAndSet(current, current - quantity)) {
                return true;
            }
        }
    }

    public int stockOf(String productId) {
        AtomicInteger available = stock.get(productId);
        return available == null ? 0 : available.get();
    }
}
