# Order Processing with Apache Kafka

Event-driven order processing built with **Java 21, Spring Boot 3.5 and Apache Kafka**. An order placed through a REST API is published as an `OrderEvent` to the `orders.created` topic; an inventory consumer (consumer group `inventory-service`) reserves stock atomically.

> Portfolio project by Rushikesh Jadhav (Pune, India), a Java backend developer working with Spring Boot, Kafka and AWS. It demonstrates event-driven design honestly as a single deployable with clearly separated producer and consumer components, structured so each can be split into its own microservice.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /api/orders| API[OrderController]
    API --> P[OrderProducer]
    P -->|OrderEvent keyed by orderId| K[(Kafka topic orders.created)]
    K --> IC[InventoryConsumer group inventory-service]
    IC --> S[(In-memory stock)]
```

## Key design decisions

- **Keyed by `orderId`** so all events for one order keep partition ordering.
- **JSON serialisation** with a trusted package and an explicit default type, rather than relying on type headers alone.
- **Atomic stock reservation** with a compare-and-set loop, so concurrent consumers cannot oversell.
- **202 Accepted** from the API: publishing is asynchronous, the order is not confirmed until the consumer reserves stock.
- **KRaft mode** Kafka in Docker Compose, no ZooKeeper.

## Tech stack

Java 21 · Spring Boot 3.5 · Spring Kafka · Apache Kafka 3.9 · Docker Compose · Maven · JUnit 5 · GitHub Actions CI · Dependabot

## Run locally

```bash
docker compose up -d
mvn spring-boot:run
```

Place an order:

```bash
curl -X POST localhost:8080/api/orders -H 'Content-Type: application/json' -d '{"customerId":"cust-1","productId":"laptop","quantity":2,"amount":1999.00}'
```

Check remaining stock: `curl localhost:8080/api/orders/inventory/laptop`

Seeded products: `laptop` (10), `phone` (25), `headphones` (50).

## Tests and CI

`mvn verify` runs unit tests for stock reservation, insufficient stock and unknown products, no broker needed. GitHub Actions builds on every push and pull request.

## Roadmap

- Split producer and consumer into separate services with their own databases
- Dead-letter topic and retry with back-off
- Schema Registry with Avro contracts
- Testcontainers integration tests with a real broker
- Deploy to AWS (MSK + ECS)
