package com.banking.payments.initiation;

import com.banking.payments.common.events.PaymentAcceptedResponse;
import com.banking.payments.common.events.PaymentCommand;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentInitiationController {

    private final PaymentInitiationService initiationService;

    public PaymentInitiationController(PaymentInitiationService initiationService) {
        this.initiationService = initiationService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    PaymentAcceptedResponse initiate(@RequestHeader("X-Idempotency-Key") String idempotencyKey,
                                     @Valid @RequestBody PaymentCommand command) {
        return initiationService.initiate(idempotencyKey, command);
    }
}
