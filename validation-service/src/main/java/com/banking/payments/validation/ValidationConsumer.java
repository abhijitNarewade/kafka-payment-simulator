package com.banking.payments.validation;

import com.banking.payments.common.events.PaymentEvent;
import com.banking.payments.common.events.PaymentStatus;
import com.banking.payments.common.events.PaymentType;
import com.banking.payments.common.kafka.PaymentTopics;
import com.banking.payments.common.stage.PaymentStagePublisher;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Map;

@Component
public class ValidationConsumer {

    private final PaymentStagePublisher stagePublisher;

    public ValidationConsumer(PaymentStagePublisher stagePublisher) {
        this.stagePublisher = stagePublisher;
    }

    @RetryableTopic(attempts = "3", backoff = @Backoff(delay = 1000, multiplier = 2.0), dltTopicSuffix = ".retry-dlt")
    @KafkaListener(topics = PaymentTopics.INITIATED, groupId = "validation-service")
    public void validate(PaymentEvent event) {
        try {
            require(event.debtorAccount().matches("\\d{10,16}"), "INVALID_DEBTOR", "Invalid debtor account");
            require(event.creditorAccount().matches("\\d{10,16}"), "INVALID_CREDITOR", "Invalid creditor account");
            require(event.creditorIfsc().matches("^[A-Z]{4}0[A-Z0-9]{6}$"), "INVALID_IFSC", "Invalid IFSC");
            require(event.amount().compareTo(BigDecimal.ZERO) > 0, "INVALID_AMOUNT", "Amount must be positive");
            if (event.paymentType() == PaymentType.RTGS) {
                require(event.amount().compareTo(new BigDecimal("200000.00")) >= 0, "RTGS_MINIMUM", "RTGS minimum is INR 200000");
            }
            stagePublisher.publish(event, PaymentStatus.VALIDATED, PaymentTopics.VALIDATED,
                    Map.of("validatedBy", "validation-service"), null, null);
        } catch (StageException exception) {
            stagePublisher.fail(event, exception.code(), exception.getMessage());
        }
    }

    private void require(boolean condition, String code, String message) {
        if (!condition) {
            throw new StageException(code, message);
        }
    }

    private static class StageException extends RuntimeException {
        private final String code;

        StageException(String code, String message) {
            super(message);
            this.code = code;
        }

        String code() {
            return code;
        }
    }
}
