package com.banking.payments.initiation;

import com.banking.payments.common.store.PaymentProjection;
import com.banking.payments.common.store.PaymentQueryRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentQueryController {

    private final PaymentQueryRepository queryRepository;

    public PaymentQueryController(PaymentQueryRepository queryRepository) {
        this.queryRepository = queryRepository;
    }

    @GetMapping("/{paymentId}")
    PaymentProjection status(@PathVariable("paymentId") String paymentId) {
        return queryRepository.findByPaymentId(paymentId)
                .orElseThrow(() -> new IllegalArgumentException("Payment not found: " + paymentId));
    }
}
