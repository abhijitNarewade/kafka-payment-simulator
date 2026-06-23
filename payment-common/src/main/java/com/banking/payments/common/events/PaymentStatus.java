package com.banking.payments.common.events;

public enum PaymentStatus {
    INITIATED,
    VALIDATED,
    ENRICHED,
    RISK_APPROVED,
    RISK_REJECTED,
    ROUTED,
    SETTLED,
    NOTIFIED,
    FAILED,
    COMPENSATED
}
