package com.banking.payments.risk;

import com.banking.payments.common.events.PaymentEvent;
import com.banking.payments.common.events.PaymentStatus;
import com.banking.payments.common.kafka.PaymentTopics;
import com.banking.payments.common.stage.PaymentStagePublisher;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Map;

@Component
public class RiskConsumer {

    private static final BigDecimal HIGH_RISK_THRESHOLD = new BigDecimal("5000000.00");

    private final PaymentStagePublisher stagePublisher;

    public RiskConsumer(PaymentStagePublisher stagePublisher) {
        this.stagePublisher = stagePublisher;
    }

    @KafkaListener(topics = PaymentTopics.ENRICHED, groupId = "risk-service")
    public void riskCheck(PaymentEvent event) {
        if (event.amount().compareTo(HIGH_RISK_THRESHOLD) > 0) {
            stagePublisher.fail(event, "HIGH_RISK_AMOUNT", "Payment requires manual review");
            return;
        }
        stagePublisher.publish(event, PaymentStatus.RISK_APPROVED, PaymentTopics.RISK_APPROVED,
                Map.of("riskScore", riskScore(event), "riskDecision", "APPROVED"), null, null);
    }

    private String riskScore(PaymentEvent event) {
        int baseScore = event.amount().compareTo(new BigDecimal("200000.00")) > 0 ? 42 : 18;
        return String.valueOf(baseScore);
    }
}
