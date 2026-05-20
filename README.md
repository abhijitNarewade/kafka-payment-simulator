# ⚡ kafka-payment-simulator

> A **Spring Boot + Apache Kafka** event-driven NEFT payment processing simulator demonstrating transaction lifecycle, idempotency, dead-letter queues, exactly-once semantics, and Saga pattern orchestration.

[![Java](https://img.shields.io/badge/Java-17+-orange.svg)](https://openjdk.org/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2-green.svg)](https://spring.io/projects/spring-boot)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.6-black.svg)](https://kafka.apache.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## 📌 Overview

Simulates a production-grade **NEFT payment processing pipeline** using event-driven architecture on Apache Kafka. Demonstrates patterns used in real banking payment systems.

### Key Patterns Demonstrated
- ✅ **Idempotent transaction handling** — duplicate payment detection via idempotency keys
- ✅ **Saga pattern** — distributed transaction orchestration across microservices
- ✅ **Dead-Letter Queue (DLQ)** — failed payment retry and poison message handling
- ✅ **Exactly-once semantics** — Kafka transactional producers
- ✅ **Event sourcing** — full payment lifecycle audit trail
- ✅ **CQRS** — separate read/write models for payment data

---

## 🏗️ Architecture

```
┌──────────────┐     ┌─────────────────────────────────────────────────┐
│  Payment API │────▶│              Apache Kafka Topics                 │
│ (REST/HTTP)  │     │                                                  │
└──────────────┘     │  payment.initiated  ──▶  ValidationService      │
                     │  payment.validated  ──▶  FraudCheckService      │
                     │  payment.approved   ──▶  SettlementService      │
                     │  payment.settled    ──▶  NotificationService    │
                     │  payment.failed     ──▶  DLQ + RetryService     │
                     └─────────────────────────────────────────────────┘
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Language | Java 17 |
| Framework | Spring Boot 3.2 |
| Messaging | Apache Kafka 3.6 |
| Persistence | PostgreSQL + Redis |
| Containerization | Docker Compose |
| Build | Maven |

---

## 🚀 Getting Started

### Run with Docker Compose
```bash
git clone https://github.com/abhijitnarewade/kafka-payment-simulator.git
cd kafka-payment-simulator
docker-compose up -d
```

Services started:
- **Kafka** → `localhost:9092`
- **Zookeeper** → `localhost:2181`
- **Payment API** → `localhost:8081`
- **Kafka UI** → `localhost:8080`
- **PostgreSQL** → `localhost:5432`

### Simulate a Payment
```bash
curl -X POST http://localhost:8081/api/payments/neft \
  -H "Content-Type: application/json" \
  -H "X-Idempotency-Key: unique-key-001" \
  -d '{
    "senderAccount": "1234567890",
    "beneficiaryAccount": "9876543210",
    "ifscCode": "HDFC0001234",
    "amount": 50000,
    "remarks": "Invoice payment"
  }'
```

### Watch Events Flow
```bash
# Open Kafka UI at http://localhost:8080 to watch real-time event flow
# Or use CLI:
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic payment.initiated --from-beginning
```

---

## 📂 Project Structure

```
kafka-payment-simulator/
├── src/main/java/com/banking/kafka/
│   ├── api/
│   │   └── PaymentController.java        # REST API to initiate payments
│   ├── producer/
│   │   └── PaymentEventProducer.java     # Kafka transactional producer
│   ├── consumer/
│   │   ├── ValidationConsumer.java       # Validates payment details
│   │   ├── FraudCheckConsumer.java       # Fraud detection logic
│   │   ├── SettlementConsumer.java       # NEFT batch settlement
│   │   ├── NotificationConsumer.java     # SMS/email notification
│   │   └── DlqConsumer.java              # Dead-letter queue handler
│   ├── saga/
│   │   └── PaymentSagaOrchestrator.java  # Saga pattern implementation
│   ├── idempotency/
│   │   └── IdempotencyService.java       # Duplicate detection via Redis
│   └── model/
│       ├── PaymentEvent.java
│       └── PaymentStatus.java
├── docker-compose.yml
├── pom.xml
└── README.md
```

---

## 🔑 Key Implementation Highlights

### Idempotency
```java
// Every payment carries an idempotency key
// Redis checks for duplicate submissions within 24 hours
@PostMapping("/neft")
public ResponseEntity<?> initiatePayment(
    @RequestHeader("X-Idempotency-Key") String idempotencyKey,
    @RequestBody PaymentRequest request) {

    if (idempotencyService.isDuplicate(idempotencyKey)) {
        return ResponseEntity.ok(idempotencyService.getCachedResponse(idempotencyKey));
    }
    // ... process payment
}
```

### Dead-Letter Queue
```java
// Failed payments after 3 retries go to DLQ for manual review
@KafkaListener(topics = "${kafka.topics.dlq}")
public void handleDeadLetter(PaymentEvent event) {
    log.error("Payment failed after max retries: {}", event.getUtrNumber());
    alertService.notifyOpsTeam(event);
    auditService.recordFailure(event);
}
```

---

## 📄 License

MIT — see [LICENSE](LICENSE)

---
*Built by [Abhijit Narewade](https://linkedin.com/in/abhijit-narewade) — Principal Engineer, Banking Technology & AI Systems*
