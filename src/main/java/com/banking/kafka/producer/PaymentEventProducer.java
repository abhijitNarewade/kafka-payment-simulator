package com.banking.kafka.producer;

import com.banking.kafka.model.PaymentEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.CompletableFuture;

/**
 * Kafka Transactional Producer for payment events.
 * Uses exactly-once semantics via Kafka transactions.
 */
@Slf4j
@Component
public class PaymentEventProducer {

    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;

    public static final String TOPIC_INITIATED  = "payment.initiated";
    public static final String TOPIC_VALIDATED  = "payment.validated";
    public static final String TOPIC_APPROVED   = "payment.approved";
    public static final String TOPIC_SETTLED    = "payment.settled";
    public static final String TOPIC_FAILED     = "payment.failed";
    public static final String TOPIC_DLQ        = "payment.dlq";

    public PaymentEventProducer(KafkaTemplate<String, PaymentEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Transactional("kafkaTransactionManager")
    public void publishPaymentInitiated(PaymentEvent event) {
        publish(TOPIC_INITIATED, event);
    }

    @Transactional("kafkaTransactionManager")
    public void publishPaymentValidated(PaymentEvent event) {
        publish(TOPIC_VALIDATED, event);
    }

    @Transactional("kafkaTransactionManager")
    public void publishPaymentApproved(PaymentEvent event) {
        publish(TOPIC_APPROVED, event);
    }

    @Transactional("kafkaTransactionManager")
    public void publishPaymentSettled(PaymentEvent event) {
        publish(TOPIC_SETTLED, event);
    }

    @Transactional("kafkaTransactionManager")
    public void publishPaymentFailed(PaymentEvent event) {
        publish(TOPIC_FAILED, event);
    }

    @Transactional("kafkaTransactionManager")
    public void publishToDlq(PaymentEvent event) {
        log.warn("Sending event to DLQ. UTR: {}, Reason: {}", event.getUtrNumber(), event.getFailureReason());
        publish(TOPIC_DLQ, event);
    }

    private void publishPaymentEvent(String topic, PaymentEvent event) {
        CompletableFuture<SendResult<String, PaymentEvent>> future =
            kafkaTemplate.send(topic, event.getUtrNumber(), event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish event to topic {}: {}", topic, ex.getMessage());
            } else {
                log.debug("Event published to {} [partition={}, offset={}]",
                    topic,
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            }
        });
    }

    private void publish(String topic, PaymentEvent event) {
        log.info("Publishing event to topic={} utr={} status={}", topic, event.getUtrNumber(), event.getStatus());
        publishPaymentEvent(topic, event);
    }
}
