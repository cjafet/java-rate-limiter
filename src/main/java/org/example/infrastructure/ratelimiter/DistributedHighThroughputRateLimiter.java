package org.example.infrastructure.ratelimiter;

import org.example.application.ports.DistributedKeyValueStore;
import org.example.application.ports.Logger;
import org.example.application.ports.RateLimiter;
import org.example.domain.TokenBucket;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class DistributedHighThroughputRateLimiter implements RateLimiter {

    private final DistributedKeyValueStore keyValueStore;
    private final Logger logger;
    private final int numShards;
    private final int refillRatePerSecond;
    private final int bucketCapacity;
    final ConcurrentHashMap<String, TokenBucket> localBuckets = new ConcurrentHashMap<>();

    public DistributedHighThroughputRateLimiter(DistributedKeyValueStore keyValueStore, Logger logger, int numShards, int bucketCapacity, int refillRatePerSecond) {
        this.keyValueStore = keyValueStore;
        this.logger = logger;
        this.numShards = numShards;
        this.bucketCapacity = bucketCapacity;
        this.refillRatePerSecond = refillRatePerSecond;
    }

    @Override
    public CompletableFuture<Boolean> isAllowed(String key, int limit) {

        String shardedKey = generateKey(key);

        TokenBucket bucket = localBuckets.computeIfAbsent(
                shardedKey,
                k -> new TokenBucket(bucketCapacity, refillRatePerSecond)
        );

        if (bucket.tryConsume()) {
            return CompletableFuture.completedFuture(true);
        }


        try {
            return keyValueStore.incrementByAndExpire(shardedKey, 1, 60)
                    .thenApply(count -> count <= limit)
                    .exceptionally(ex -> {
                        logger.error("Rate limiter error: " + ex.getMessage());
                        return false; // Fail closed (deny request on error)
                    });
        } catch (Exception e) {
            return CompletableFuture.completedFuture(false);
        }
    }

    // IMPLEMENTS KEY REPLICATION
    String generateKey(String key) {
        // Pick a shard (ThreadLocalRandom = thread-safe)
        int shardId = ThreadLocalRandom.current().nextInt(this.numShards);
        // Generate and distribute sharded keys across different nodes in the cluster
        String shardedKey = key + ":shard:" + shardId;
        return shardedKey;
    }
}
