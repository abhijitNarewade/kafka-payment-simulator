package com.banking.payments.common.store;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public class PaymentQueryRepository {

    private final JdbcTemplate jdbcTemplate;

    public PaymentQueryRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public Optional<PaymentProjection> findByPaymentId(String paymentId) {
        return jdbcTemplate.query("""
                SELECT payment_id, payment_type, payment_status, amount, currency,
                       debtor_account, creditor_account, updated_at
                FROM payment_projection
                WHERE payment_id = ?
                """, (rs, rowNum) -> new PaymentProjection(
                rs.getString("payment_id"),
                rs.getString("payment_type"),
                rs.getString("payment_status"),
                rs.getBigDecimal("amount"),
                rs.getString("currency"),
                rs.getString("debtor_account"),
                rs.getString("creditor_account"),
                rs.getTimestamp("updated_at").toInstant()
        ), paymentId).stream().findFirst();
    }
}
