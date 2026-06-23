package com.banking.payments.common.events;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.math.BigDecimal;

public record PaymentCommand(
        @NotBlank @Pattern(regexp = "\\d{10,16}") String debtorAccount,
        @NotBlank @Pattern(regexp = "\\d{10,16}") String creditorAccount,
        @NotBlank @Pattern(regexp = "^[A-Z]{4}0[A-Z0-9]{6}$") String creditorIfsc,
        @NotBlank String creditorName,
        @NotNull PaymentType paymentType,
        @NotNull @DecimalMin("1.00") BigDecimal amount,
        String currency,
        String remittanceInformation) {
}
