package com.banking.payments.notification;

import com.banking.payments.common.events.PaymentEvent;
import com.banking.payments.common.events.PaymentStatus;
import com.banking.payments.common.kafka.PaymentTopics;
import com.banking.payments.common.stage.PaymentStagePublisher;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class NotificationConsumer {

    private final PaymentStagePublisher stagePublisher;

    public NotificationConsumer(PaymentStagePublisher stagePublisher) {
        this.stagePublisher = stagePublisher;
    }

    @KafkaListener(topics = PaymentTopics.SETTLED, groupId = "notification-service")
    public void notifyCustomer(PaymentEvent event) {
        stagePublisher.publish(event, PaymentStatus.NOTIFIED, PaymentTopics.NOTIFIED,
                Map.of("notificationChannel", "SMS_EMAIL", "notificationStatus", "QUEUED"), null, null);
    }
}
