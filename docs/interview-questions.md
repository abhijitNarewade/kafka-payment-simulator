# Principal Engineer Interview Questions

## 1. Why key Kafka messages by `paymentId`?

It preserves ordering for all events belonging to one payment while allowing
different payments to process in parallel across partitions.

## 2. How is idempotency handled?

The initiation service requires `X-Idempotency-Key`. Redis reserves the key for
24 hours. Duplicate submissions return the existing payment ID instead of
creating another debit instruction.

## 3. Where is CQRS represented?

Commands enter through `POST /api/v1/payments`. Reads use the
`payment_projection` table through `GET /api/v1/payments/{paymentId}`. The
event store remains the source of truth.

## 4. Where is event sourcing represented?

Every stage writes an immutable event to `payment_event_store`, including the
event type, full payload, payment ID, and timestamp.

## 5. What does exactly-once mean here?

The simulator configures Kafka idempotent transactional producers and
read-committed consumers. In a real banking platform, the database write,
outbox, publish, and offset handling need a carefully designed transactional
boundary and replay strategy.

## 6. How would this scale to millions of payments daily?

Increase partitions, scale consumers horizontally by consumer group, keep
messages small, use compact event keys, isolate hot banks or rails if needed,
monitor consumer lag, and partition database projections by business date.

## 7. How is the Saga pattern modeled?

Each service owns a local step and emits the next event. Failures produce failed
events and DLQ records. Compensation can be added as another event path, such as
`payment.compensation-requested.v1`.

## 8. How would you handle replay?

Replay from the event store or Kafka retention into a fresh projection. Consumers
must be idempotent and able to ignore already-applied event IDs.

## 9. Why have a DLQ?

DLQs protect the main flow from poison messages and provide an operations queue
for manual repair, reconciliation, and root-cause analysis.

## 10. What would be added for real NEFT/RTGS integration?

HSM-backed signing, maker-checker controls, core banking debit holds, sanction
screening, settlement file generation, reconciliation, RBI/network adapters,
strong audit, retention policy, and operational runbooks.
