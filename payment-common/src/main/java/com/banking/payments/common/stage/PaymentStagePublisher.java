package com.banking.payments.common.stage;

import com.banking.payments.common.events.PaymentEvent;
import com.banking.payments.common.events.PaymentStatus;
import com.banking.payments.common.kafka.PaymentEventPublisher;
import com.banking.payments.common.kafka.PaymentTopics;
import com.banking.payments.common.store.EventStoreRepository;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Component
public class PaymentStagePublisher {

    private final PaymentEventPublisher publisher;
    private final EventStoreRepository eventStore;

    public PaymentStagePublisher(PaymentEventPublisher publisher, EventStoreRepository eventStore) {
        this.publisher = publisher;
        this.eventStore = eventStore;
    }

    public void publish(PaymentEvent current, PaymentStatus status, String topic, Map<String, String> attributes,
                        String route, String settlementReference) {
        Map<String, String> merged = new HashMap<>(current.attributes());
        merged.putAll(attributes);
        PaymentEvent next = new PaymentEvent("EVT-" + UUID.randomUUID(), current.paymentId(),
                current.idempotencyKey(), current.paymentType(), status, current.debtorAccount(),
                current.creditorAccount(), current.creditorIfsc(), current.creditorName(), current.amount(),
                current.currency(), current.remittanceInformation(), route == null ? current.route() : route,
                settlementReference == null ? current.settlementReference() : settlementReference,
                current.retryCount(), null, null, merged, Instant.now());
        eventStore.append(next);
        eventStore.updateProjection(next);
        publisher.publish(topic, next);
    }

    public void fail(PaymentEvent current, String code, String reason) {
        PaymentEvent failed = current.withFailure(code, reason);
        eventStore.append(failed);
        eventStore.updateProjection(failed);
        publisher.publish(PaymentTopics.FAILED, failed);
        publisher.publish(PaymentTopics.DLQ, failed);
    }
}
