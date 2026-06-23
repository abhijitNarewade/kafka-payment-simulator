package com.banking.payments.common.kafka;

public final class PaymentTopics {

    public static final String INITIATED = "payment.initiated.v1";
    public static final String VALIDATED = "payment.validated.v1";
    public static final String ENRICHED = "payment.enriched.v1";
    public static final String RISK_APPROVED = "payment.risk-approved.v1";
    public static final String ROUTED = "payment.routed.v1";
    public static final String SETTLED = "payment.settled.v1";
    public static final String NOTIFIED = "payment.notified.v1";
    public static final String FAILED = "payment.failed.v1";
    public static final String DLQ = "payment.dlq.v1";

    private PaymentTopics() {
    }
}
