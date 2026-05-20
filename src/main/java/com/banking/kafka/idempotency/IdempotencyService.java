package com.banking.kafka.idempotency;

import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Idempotency Service — prevents duplicate payment submissions.
 *
 * Clients must send a unique X-Idempotency-Key header with each request.
 * If the same key is received within 24 hours, the cached response is returned
 * without re-processing the payment. This is critical in payment systems to
 * prevent accidental double-debits from network retries or client errors.
 */
@Slf4j
@Service
public class IdempotencyService {

    private static final String KEY_PREFIX = "payment:idempotency:";
    private static final Duration TTL = Duration.ofHours(24);

    private final RedisTemplate<String, String> redisTemplate;

    public IdempotencyService(RedisTemplate<String, String> redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    /**
     * Check if an idempotency key has already been used.
     */
    public boolean isDuplicate(String idempotencyKey) {
        String redisKey = KEY_PREFIX + idempotencyKey;
        Boolean exists = redisTemplate.hasKey(redisKey);
        if (Boolean.TRUE.equals(exists)) {
            log.warn("Duplicate payment request detected for idempotency key: {}", idempotencyKey);
            return true;
        }
        return false;
    }

    /**
     * Record a new idempotency key with its response payload.
     */
    public void record(String idempotencyKey, String utrNumber) {
        String redisKey = KEY_PREFIX + idempotencyKey;
        redisTemplate.opsForValue().set(redisKey, utrNumber, TTL);
        log.debug("Idempotency key recorded: {} -> {}", idempotencyKey, utrNumber);
    }

    /**
     * Get the UTR number for a previously processed idempotency key.
     */
    public String getCachedUtr(String idempotencyKey) {
        return redisTemplate.opsForValue().get(KEY_PREFIX + idempotencyKey);
    }
}
