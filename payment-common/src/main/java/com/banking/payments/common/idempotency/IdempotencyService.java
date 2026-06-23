package com.banking.payments.common.idempotency;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;

@Service
public class IdempotencyService {

    private static final String PREFIX = "payment:idempotency:";
    private static final Duration TTL = Duration.ofHours(24);

    private final StringRedisTemplate redisTemplate;

    public IdempotencyService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public Optional<String> findPaymentId(String key) {
        return Optional.ofNullable(redisTemplate.opsForValue().get(PREFIX + key));
    }

    public boolean reserve(String key, String paymentId) {
        Boolean success = redisTemplate.opsForValue().setIfAbsent(PREFIX + key, paymentId, TTL);
        return Boolean.TRUE.equals(success);
    }
}
