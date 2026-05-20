package com.banking.kafka.consumer;

import com.banking.kafka.model.PaymentEvent;
import com.banking.kafka.producer.PaymentEventProducer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * Validates payment details: account number format, IFSC, amount limits.
 * Uses @RetryableTopic for automatic retry with exponential backoff.
 * After max retries, event is automatically routed to the DLQ.
 */
@Slf4j
@Component
public class ValidationConsumer {

    private final PaymentEventProducer producer;

    public ValidationConsumer(PaymentEventProducer producer) {
        this.producer = producer;
    }

    @RetryableTopic(
        attempts = "3",
        backoff = @Backoff(delay = 1000, multiplier = 2.0),
        dltTopicSuffix = "-dlt"
    )
    @KafkaListener(topics = PaymentEventProducer.TOPIC_INITIATED,
                   groupId = "validation-service",
                   containerFactory = "kafkaListenerContainerFactory")
    public void validate(PaymentEvent event) {
        log.info("Validating payment: utr={} amount={}", event.getUtrNumber(), event.getAmount());

        try {
            validateAccountNumber(event.getSenderAccount());
            validateAccountNumber(event.getBeneficiaryAccount());
            validateIfsc(event.getIfscCode());
            validateAmount(event);

            event.setStatus("VALIDATED");
            producer.publishPaymentValidated(event);
            log.info("Payment validated successfully: {}", event.getUtrNumber());

        } catch (ValidationException e) {
            log.error("Validation failed for {}: {}", event.getUtrNumber(), e.getMessage());
            event.setStatus("VALIDATION_FAILED");
            event.setFailureReason(e.getMessage());
            producer.publishPaymentFailed(event);
        }
    }

    private void validateAccountNumber(String account) {
        if (account == null || !account.matches("\\d{10,16}")) {
            throw new ValidationException("Invalid account number: " + account);
        }
    }

    private void validateIfsc(String ifsc) {
        if (ifsc == null || !ifsc.matches("[A-Z]{4}0[A-Z0-9]{6}")) {
            throw new ValidationException("Invalid IFSC code: " + ifsc);
        }
    }

    private void validateAmount(PaymentEvent event) {
        if (event.getAmount() == null || event.getAmount().doubleValue() <= 0) {
            throw new ValidationException("Amount must be greater than 0");
        }
        if ("RTGS".equals(event.getPaymentType()) && event.getAmount().doubleValue() < 200000) {
            throw new ValidationException("RTGS minimum amount is ₹2,00,000");
        }
    }

    static class ValidationException extends RuntimeException {
        ValidationException(String message) { super(message); }
    }
}
