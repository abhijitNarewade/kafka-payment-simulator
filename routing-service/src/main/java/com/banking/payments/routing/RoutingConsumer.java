package com.banking.payments.routing;

import com.banking.payments.common.events.PaymentEvent;
import com.banking.payments.common.events.PaymentStatus;
import com.banking.payments.common.events.PaymentType;
import com.banking.payments.common.kafka.PaymentTopics;
import com.banking.payments.common.stage.PaymentStagePublisher;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class RoutingConsumer {

    private final PaymentStagePublisher stagePublisher;

    public RoutingConsumer(PaymentStagePublisher stagePublisher) {
        this.stagePublisher = stagePublisher;
    }

    @KafkaListener(topics = PaymentTopics.RISK_APPROVED, groupId = "routing-service")
    public void route(PaymentEvent event) {
        String route = event.paymentType() == PaymentType.RTGS ? "RTGS_REAL_TIME_GROSS_SETTLEMENT" : "NEFT_BATCH_SETTLEMENT";
        stagePublisher.publish(event, PaymentStatus.ROUTED, PaymentTopics.ROUTED,
                Map.of("routeSelectedBy", "routing-service"), route, null);
    }
}
