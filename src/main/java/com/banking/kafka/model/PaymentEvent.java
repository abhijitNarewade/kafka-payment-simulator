package com.banking.kafka.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentEvent {
    private String utrNumber;
    private String idempotencyKey;
    private String paymentType;        // NEFT or RTGS
    private String senderAccount;
    private String beneficiaryAccount;
    private String ifscCode;
    private BigDecimal amount;
    private String remarks;
    private String status;             // INITIATED, VALIDATED, APPROVED, SETTLED, FAILED
    private String failureReason;
    private int retryCount;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
