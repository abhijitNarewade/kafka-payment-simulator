package com.banking.payments.common.events;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentEventTest {

    @Test
    void advancesStatusWithoutChangingPaymentIdentity() {
        PaymentEvent event = new PaymentEvent("evt-1", "pay-1", "idem-1", PaymentType.NEFT,
                PaymentStatus.INITIATED, "1234567890", "9876543210", "HDFC0001234",
                "Acme", new BigDecimal("1000.00"), "INR", "invoice", null, null, 0,
                null, null, Map.of(), Instant.now());

        PaymentEvent validated = event.advance(PaymentStatus.VALIDATED, Map.of("validatedBy", "validation-service"));

        assertThat(validated.paymentId()).isEqualTo("pay-1");
        assertThat(validated.status()).isEqualTo(PaymentStatus.VALIDATED);
        assertThat(validated.attributes()).containsEntry("validatedBy", "validation-service");
    }
}
