package com.rushikesh.orders.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class InventoryConsumerTest {

    @Test
    void reservesStockWhenAvailable() {
        InventoryConsumer consumer = new InventoryConsumer();
        assertThat(consumer.reserve("laptop", 3)).isTrue();
        assertThat(consumer.stockOf("laptop")).isEqualTo(7);
    }

    @Test
    void rejectsWhenStockIsInsufficient() {
        InventoryConsumer consumer = new InventoryConsumer();
        assertThat(consumer.reserve("laptop", 11)).isFalse();
        assertThat(consumer.stockOf("laptop")).isEqualTo(10);
    }

    @Test
    void rejectsUnknownProduct() {
        InventoryConsumer consumer = new InventoryConsumer();
        assertThat(consumer.reserve("unknown", 1)).isFalse();
    }
}
