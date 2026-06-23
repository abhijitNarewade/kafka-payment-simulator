package com.banking.payments.initiation;

import com.banking.payments.common.events.PaymentAcceptedResponse;
import com.banking.payments.common.events.PaymentCommand;
import com.banking.payments.common.events.PaymentEvent;
import com.banking.payments.common.events.PaymentStatus;
import com.banking.payments.common.idempotency.IdempotencyService;
import com.banking.payments.common.kafka.PaymentEventPublisher;
import com.banking.payments.common.kafka.PaymentTopics;
import com.banking.payments.common.store.EventStoreRepository;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Service
public class PaymentInitiationService {

    private final IdempotencyService idempotencyService;
    private final PaymentEventPublisher publisher;
    private final EventStoreRepository eventStore;

    public PaymentInitiationService(IdempotencyService idempotencyService, PaymentEventPublisher publisher,
                                    EventStoreRepository eventStore) {
        this.idempotencyService = idempotencyService;
        this.publisher = publisher;
        this.eventStore = eventStore;
    }

    public PaymentAcceptedResponse initiate(String idempotencyKey, PaymentCommand command) {
        return idempotencyService.findPaymentId(idempotencyKey)
                .map(paymentId -> new PaymentAcceptedResponse(paymentId, idempotencyKey, PaymentStatus.INITIATED, Instant.now()))
                .orElseGet(() -> createPayment(idempotencyKey, command));
    }

    private PaymentAcceptedResponse createPayment(String idempotencyKey, PaymentCommand command) {
        String paymentId = "PAY-" + UUID.randomUUID();
        if (!idempotencyService.reserve(idempotencyKey, paymentId)) {
            String existingPaymentId = idempotencyService.findPaymentId(idempotencyKey).orElse(paymentId);
            return new PaymentAcceptedResponse(existingPaymentId, idempotencyKey, PaymentStatus.INITIATED, Instant.now());
        }

        PaymentEvent event = new PaymentEvent("EVT-" + UUID.randomUUID(), paymentId, idempotencyKey,
                command.paymentType(), PaymentStatus.INITIATED, command.debtorAccount(),
                command.creditorAccount(), command.creditorIfsc(), command.creditorName(),
                command.amount(), command.currency() == null ? "INR" : command.currency(),
                command.remittanceInformation(), null, null, 0, null, null,
                Map.of("source", "payment-initiation-service"), Instant.now());

        eventStore.append(event);
        eventStore.updateProjection(event);
        publisher.publish(PaymentTopics.INITIATED, event);
        return new PaymentAcceptedResponse(paymentId, idempotencyKey, PaymentStatus.INITIATED, event.occurredAt());
    }
}
