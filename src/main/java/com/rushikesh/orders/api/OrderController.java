package com.rushikesh.orders.api;

import com.rushikesh.orders.consumer.InventoryConsumer;
import com.rushikesh.orders.domain.OrderEvent;
import com.rushikesh.orders.producer.OrderProducer;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderProducer producer;
    private final InventoryConsumer inventory;

    public OrderController(OrderProducer producer, InventoryConsumer inventory) {
        this.producer = producer;
        this.inventory = inventory;
    }

    @PostMapping
    public ResponseEntity<Map<String, String>> createOrder(@Valid @RequestBody CreateOrderRequest request) {
        OrderEvent event = new OrderEvent(
                UUID.randomUUID().toString(),
                request.customerId(),
                request.productId(),
                request.quantity(),
                request.amount(),
                Instant.now());
        producer.publish(event);
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(Map.of("orderId", event.orderId(), "status", "ACCEPTED"));
    }

    @GetMapping("/inventory/{productId}")
    public Map<String, Object> stock(@PathVariable String productId) {
        return Map.of("productId", productId, "available", inventory.stockOf(productId));
    }

    public record CreateOrderRequest(
            @NotBlank String customerId,
            @NotBlank String productId,
            @Min(1) int quantity,
            @NotNull BigDecimal amount) {
    }
}
