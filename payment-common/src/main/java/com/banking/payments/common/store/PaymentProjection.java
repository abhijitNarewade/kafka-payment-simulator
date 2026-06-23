package com.banking.payments.common.store;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentProjection(
        String paymentId,
        String paymentType,
        String paymentStatus,
        BigDecimal amount,
        String currency,
        String debtorAccount,
        String creditorAccount,
        Instant updatedAt) {
}
