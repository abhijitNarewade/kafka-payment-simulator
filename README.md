# kafka-payment-simulator

Enterprise-grade event-driven payment simulator inspired by large-scale NEFT
and RTGS platforms processing millions of daily transactions.

The repository demonstrates payment orchestration with Apache Kafka, Spring
Boot microservices, idempotency, retries, DLQ, exactly-once publishing, Saga,
CQRS, event sourcing, PostgreSQL, Redis, OpenTelemetry, Prometheus, and Grafana.

## Architecture

```mermaid
flowchart LR
    API["Payment Initiation Service<br/>REST Command API"]
    Kafka["Apache Kafka<br/>Versioned payment topics"]
    Validation["Validation Service"]
    Enrichment["Enrichment Service"]
    Risk["Risk Service"]
    Routing["Routing Service"]
    Settlement["Settlement Service"]
    Notification["Notification Service"]
    Redis["Redis<br/>Idempotency Keys"]
    Postgres["PostgreSQL<br/>Event Store + CQRS Projection"]
    Prometheus["Prometheus"]
    Grafana["Grafana"]
    Otel["OpenTelemetry Collector"]

    API --> Redis
    API --> Postgres
    API -->|payment.initiated.v1| Kafka
    Kafka --> Validation
    Validation -->|payment.validated.v1| Kafka
    Kafka --> Enrichment
    Enrichment -->|payment.enriched.v1| Kafka
    Kafka --> Risk
    Risk -->|payment.risk-approved.v1| Kafka
    Kafka --> Routing
    Routing -->|payment.routed.v1| Kafka
    Kafka --> Settlement
    Settlement -->|payment.settled.v1| Kafka
    Kafka --> Notification
    Notification -->|payment.notified.v1| Kafka
    Validation -. failure .-> Kafka
    Risk -. failure .-> Kafka
    Kafka -. payment.dlq.v1 .-> Postgres
    API --> Prometheus
    Validation --> Prometheus
    Enrichment --> Prometheus
    Risk --> Prometheus
    Routing --> Prometheus
    Settlement --> Prometheus
    Notification --> Prometheus
    Prometheus --> Grafana
    API --> Otel
```

## Sequence

```mermaid
sequenceDiagram
    participant Client
    participant API as Payment Initiation
    participant Redis
    participant Kafka
    participant V as Validation
    participant E as Enrichment
    participant R as Risk
    participant Route as Routing
    participant S as Settlement
    participant N as Notification
    participant DB as Event Store / Projection

    Client->>API: POST /api/v1/payments + X-Idempotency-Key
    API->>Redis: reserve idempotency key
    API->>DB: append INITIATED + projection
    API->>Kafka: payment.initiated.v1
    Kafka->>V: consume initiated
    V->>DB: append VALIDATED
    V->>Kafka: payment.validated.v1
    Kafka->>E: consume validated
    E->>DB: append ENRICHED
    E->>Kafka: payment.enriched.v1
    Kafka->>R: consume enriched
    R->>DB: append RISK_APPROVED or FAILED
    R->>Kafka: payment.risk-approved.v1 or payment.dlq.v1
    Kafka->>Route: consume approved
    Route->>Kafka: payment.routed.v1
    Kafka->>S: consume routed
    S->>Kafka: payment.settled.v1
    Kafka->>N: consume settled
    N->>Kafka: payment.notified.v1
```

## Modules

| Module | Responsibility |
| --- | --- |
| `payment-common` | Event schemas, topics, transactional publisher, event store, CQRS query, idempotency |
| `payment-initiation-service` | REST command API, idempotency reservation, `payment.initiated.v1` producer |
| `validation-service` | Account, IFSC, amount, and RTGS minimum validation |
| `enrichment-service` | Adds bank, rail, and priority attributes |
| `risk-service` | Simulated risk scoring and high-value rejection |
| `routing-service` | Selects NEFT batch or RTGS real-time settlement route |
| `settlement-service` | Simulates settlement reference generation |
| `notification-service` | Simulates notification dispatch |

## Kafka Topic Design

| Topic | Producer | Consumer | Purpose |
| --- | --- | --- | --- |
| `payment.initiated.v1` | Initiation | Validation | Command accepted |
| `payment.validated.v1` | Validation | Enrichment | Payment passed syntax and policy validation |
| `payment.enriched.v1` | Enrichment | Risk | Counterparty and rail metadata added |
| `payment.risk-approved.v1` | Risk | Routing | Risk decision approved |
| `payment.routed.v1` | Routing | Settlement | Settlement rail selected |
| `payment.settled.v1` | Settlement | Notification | Settlement completed |
| `payment.notified.v1` | Notification | Analytics/ops | Customer notification queued |
| `payment.failed.v1` | Any processor | Ops/reconciliation | Business failure event |
| `payment.dlq.v1` | Any processor | Manual repair | Poison message or unrecoverable failure |

## Patterns Demonstrated

- Event-driven architecture with one Kafka topic per payment stage.
- Redis-backed idempotency for duplicate command protection.
- Kafka transactional producer settings for exactly-once event publication.
- Retry with `@RetryableTopic` in the validation stage.
- DLQ routing for failed business events.
- Saga progression through immutable status transitions.
- Event sourcing through `payment_event_store`.
- CQRS read model through `payment_projection`.
- OpenTelemetry, Prometheus, and Grafana observability.

## Quick Start

Build all services:

```bash
mvn clean package
```

Run the platform:

```bash
docker compose up --build
```

Useful URLs:

- Payment API: `http://localhost:8081`
- Kafka UI: `http://localhost:9080`
- Prometheus: `http://localhost:19090`
- Grafana: `http://localhost:13000`

Default host ports are chosen to avoid collisions with other local banking demos:

- Kafka broker: `localhost:19092`
- PostgreSQL: `localhost:55432`
- Redis: `localhost:16379`
- OpenTelemetry OTLP: `localhost:14317` and `localhost:14318`

## Simulate a Payment

```bash
curl -X POST http://localhost:8081/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-Idempotency-Key: demo-key-001" \
  -d '{
    "debtorAccount": "123456789012",
    "creditorAccount": "987654321098",
    "creditorIfsc": "HDFC0001234",
    "creditorName": "Acme Suppliers",
    "paymentType": "NEFT",
    "amount": 50000.00,
    "currency": "INR",
    "remittanceInformation": "Invoice INV-1001"
  }'
```

Query the CQRS projection:

```bash
curl http://localhost:8081/api/v1/payments/{paymentId}
```

## Repository Structure

```text
kafka-payment-simulator/
|-- payment-common/
|-- payment-initiation-service/
|-- validation-service/
|-- enrichment-service/
|-- risk-service/
|-- routing-service/
|-- settlement-service/
|-- notification-service/
|-- docs/
|-- observability/
|-- Dockerfile
|-- docker-compose.yml
|-- pom.xml
`-- README.md
```

## Documentation

- [Event schemas](docs/event-schemas.md)
- [Kafka topic design](docs/kafka-topic-design.md)
- [Interview questions and answers](docs/interview-questions.md)

## License

MIT. See [LICENSE](LICENSE).
