package org.example.domain;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

public class TokenBucket {
    private final int capacity;
    private final int refillRatePerSecond;
    private AtomicInteger tokens;
    private long lastRefillTimestamp;

    public TokenBucket(int capacity, int refillRatePerSecond) {
        this.capacity = capacity;
        this.refillRatePerSecond = refillRatePerSecond;
        this.tokens = new AtomicInteger(capacity);
        this.lastRefillTimestamp = Instant.now().getEpochSecond();
    }

    public synchronized boolean tryConsume() {
        refill();
        if (tokens.get() > 0) {
            tokens.decrementAndGet();
            return true;
        }
        return false;
    }

    private void refill() {
        long now = Instant.now().getEpochSecond();
        long elapsed = now - lastRefillTimestamp;

        if (elapsed > 0) {
            int refillTokens = (int) (elapsed * refillRatePerSecond);
            int newTokens = Math.min(capacity, tokens.get() + refillTokens);
            tokens.set(newTokens);
            lastRefillTimestamp = now;
        }
    }

    public int getAvailableTokens() {
        refill();
        return tokens.get();
    }
}
