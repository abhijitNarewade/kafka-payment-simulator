package com.banking.payments.enrichment;

import com.banking.payments.common.events.PaymentEvent;
import com.banking.payments.common.events.PaymentStatus;
import com.banking.payments.common.kafka.PaymentTopics;
import com.banking.payments.common.stage.PaymentStagePublisher;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

@Component
public class EnrichmentConsumer {

    private final PaymentStagePublisher stagePublisher;

    public EnrichmentConsumer(PaymentStagePublisher stagePublisher) {
        this.stagePublisher = stagePublisher;
    }

    @KafkaListener(topics = PaymentTopics.VALIDATED, groupId = "enrichment-service")
    public void enrich(PaymentEvent event) {
        Map<String, String> attributes = new HashMap<>(event.attributes());
        attributes.put("debtorBank", "BANKCORE");
        attributes.put("creditorBank", event.creditorIfsc().substring(0, 4));
        attributes.put("priority", event.amount().signum() > 0 ? "NORMAL" : "INVALID");
        stagePublisher.publish(event, PaymentStatus.ENRICHED, PaymentTopics.ENRICHED, attributes, null, null);
    }
}
