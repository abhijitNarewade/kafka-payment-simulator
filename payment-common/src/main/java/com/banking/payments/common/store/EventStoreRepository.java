package com.banking.payments.common.store;

import com.banking.payments.common.events.PaymentEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;

@Repository
public class EventStoreRepository {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public EventStoreRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public void append(PaymentEvent event) {
        jdbcTemplate.update("""
                INSERT INTO payment_event_store
                (event_id, payment_id, event_type, event_payload, occurred_at)
                VALUES (?, ?, ?, ?::jsonb, ?)
                ON CONFLICT (event_id) DO NOTHING
                """, event.eventId(), event.paymentId(), event.status().name(), toJson(event),
                Timestamp.from(event.occurredAt()));
    }

    public void updateProjection(PaymentEvent event) {
        jdbcTemplate.update("""
                INSERT INTO payment_projection
                (payment_id, payment_type, payment_status, amount, currency, debtor_account, creditor_account, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (payment_id) DO UPDATE SET
                    payment_status = excluded.payment_status,
                    updated_at = excluded.updated_at
                """, event.paymentId(), event.paymentType().name(), event.status().name(),
                event.amount(), event.currency(), event.debtorAccount(), event.creditorAccount(),
                Timestamp.from(event.occurredAt()));
    }

    private String toJson(PaymentEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Unable to serialize event", exception);
        }
    }
}
