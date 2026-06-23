package com.banking.payments.common.kafka;

import com.banking.payments.common.events.PaymentEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class PaymentEventPublisher {

    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;

    public PaymentEventPublisher(KafkaTemplate<String, PaymentEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish(String topic, PaymentEvent event) {
        kafkaTemplate.executeInTransaction(operations -> {
            operations.send(topic, event.paymentId(), event);
            return true;
        });
    }
}
