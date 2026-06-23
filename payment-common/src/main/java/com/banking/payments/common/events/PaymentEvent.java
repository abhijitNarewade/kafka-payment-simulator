package com.banking.payments.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;

public record PaymentEvent(
        String eventId,
        String paymentId,
        String idempotencyKey,
        PaymentType paymentType,
        PaymentStatus status,
        String debtorAccount,
        String creditorAccount,
        String creditorIfsc,
        String creditorName,
        BigDecimal amount,
        String currency,
        String remittanceInformation,
        String route,
        String settlementReference,
        int retryCount,
        String failureCode,
        String failureReason,
        Map<String, String> attributes,
        Instant occurredAt) {

    public PaymentEvent advance(PaymentStatus nextStatus, Map<String, String> newAttributes) {
        return new PaymentEvent(eventId, paymentId, idempotencyKey, paymentType, nextStatus, debtorAccount,
                creditorAccount, creditorIfsc, creditorName, amount, currency, remittanceInformation, route,
                settlementReference, retryCount, failureCode, failureReason, newAttributes, Instant.now());
    }

    public PaymentEvent withFailure(String code, String reason) {
        return new PaymentEvent(eventId, paymentId, idempotencyKey, paymentType, PaymentStatus.FAILED,
                debtorAccount, creditorAccount, creditorIfsc, creditorName, amount, currency,
                remittanceInformation, route, settlementReference, retryCount + 1, code, reason,
                attributes, Instant.now());
    }
}
