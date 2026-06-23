# Event Schemas

## PaymentCommand

```json
{
  "debtorAccount": "123456789012",
  "creditorAccount": "987654321098",
  "creditorIfsc": "HDFC0001234",
  "creditorName": "Acme Suppliers",
  "paymentType": "NEFT",
  "amount": 50000.00,
  "currency": "INR",
  "remittanceInformation": "Invoice INV-1001"
}
```

## PaymentEvent

```json
{
  "eventId": "EVT-uuid",
  "paymentId": "PAY-uuid",
  "idempotencyKey": "demo-key-001",
  "paymentType": "NEFT",
  "status": "VALIDATED",
  "debtorAccount": "123456789012",
  "creditorAccount": "987654321098",
  "creditorIfsc": "HDFC0001234",
  "creditorName": "Acme Suppliers",
  "amount": 50000.00,
  "currency": "INR",
  "remittanceInformation": "Invoice INV-1001",
  "route": "NEFT_BATCH_SETTLEMENT",
  "settlementReference": "SETTLE-2026-06-22-abcd1234",
  "retryCount": 0,
  "failureCode": null,
  "failureReason": null,
  "attributes": {
    "riskScore": "18"
  },
  "occurredAt": "2026-06-22T13:00:00Z"
}
```

## Status Model

```mermaid
stateDiagram-v2
    [*] --> INITIATED
    INITIATED --> VALIDATED
    VALIDATED --> ENRICHED
    ENRICHED --> RISK_APPROVED
    ENRICHED --> FAILED
    RISK_APPROVED --> ROUTED
    ROUTED --> SETTLED
    SETTLED --> NOTIFIED
    FAILED --> COMPENSATED
```
