package com.banking.payments.common.events;

import java.time.Instant;

public record PaymentAcceptedResponse(
        String paymentId,
        String idempotencyKey,
        PaymentStatus status,
        Instant acceptedAt) {
}
