# Kafka Topic Design

## Partitioning

All payment topics use `paymentId` as the Kafka key. This preserves ordering for
one payment while allowing high horizontal throughput across many payments.

## Topic Naming

Topics use domain-oriented versioning:

```text
payment.<stage>.v1
```

This allows parallel rollout of future schemas such as `payment.initiated.v2`
without breaking older consumers.

## Exactly-Once Processing Notes

The simulator configures producer idempotence and transactional publishing:

- `enable.idempotence=true`
- `acks=all`
- `transaction-id-prefix=<service>-tx-`
- consumer `isolation.level=read_committed`

In production, the transactional boundary should include the event-store write
and Kafka offset commit using an outbox or Kafka transaction strategy. This
simulator keeps the design explicit while remaining lightweight enough to run
locally.

## DLQ Strategy

Business validation failures and unrecoverable risk failures are published to:

```text
payment.failed.v1
payment.dlq.v1
```

Retryable infrastructure failures are demonstrated with Spring Kafka
`@RetryableTopic` in the validation service.
