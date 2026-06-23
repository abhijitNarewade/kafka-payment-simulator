package com.banking.payments.settlement;

import com.banking.payments.common.events.PaymentEvent;
import com.banking.payments.common.events.PaymentStatus;
import com.banking.payments.common.kafka.PaymentTopics;
import com.banking.payments.common.stage.PaymentStagePublisher;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.util.Map;
import java.util.UUID;

@Component
public class SettlementConsumer {

    private final PaymentStagePublisher stagePublisher;

    public SettlementConsumer(PaymentStagePublisher stagePublisher) {
        this.stagePublisher = stagePublisher;
    }

    @KafkaListener(topics = PaymentTopics.ROUTED, groupId = "settlement-service")
    public void settle(PaymentEvent event) {
        String reference = "SETTLE-" + LocalDate.now() + "-" + UUID.randomUUID().toString().substring(0, 8);
        stagePublisher.publish(event, PaymentStatus.SETTLED, PaymentTopics.SETTLED,
                Map.of("settlementRail", event.route(), "settlementMode", "SIMULATED"), null, reference);
    }
}
