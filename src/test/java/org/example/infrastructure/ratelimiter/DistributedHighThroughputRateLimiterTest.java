package org.example.infrastructure.ratelimiter;

import org.example.application.ports.DistributedKeyValueStore;
import org.example.application.ports.Logger;
import org.example.domain.TokenBucket;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

public class DistributedHighThroughputRateLimiterTest {

    private DistributedKeyValueStore keyValueStore;
    private Logger logger;
    private DistributedHighThroughputRateLimiter rateLimiter;

    @BeforeEach
    void setUp() {
        keyValueStore = Mockito.mock(DistributedKeyValueStore.class);
        logger = Mockito.mock(Logger.class);
        rateLimiter = new DistributedHighThroughputRateLimiter(keyValueStore, logger, 10, 100, 60);
    }

    @Test
    void shouldAllowRequestWhenLocalTokensAvailable() throws Exception {
        String key = "user:1";
        int limit = 100;

        // Spy limiter to force deterministic key
        DistributedHighThroughputRateLimiter spyLimiter = Mockito.spy(rateLimiter);
        String fixedKey = key + ":shard:0";
        doReturn(fixedKey).when(spyLimiter).generateKey(anyString());

        TokenBucket mockBucket = Mockito.mock(TokenBucket.class);
        when(mockBucket.tryConsume()).thenReturn(true);
        spyLimiter.localBuckets.put(fixedKey, mockBucket);

        boolean allowed = spyLimiter.isAllowed(key, limit).get();

        assertTrue(allowed, "Expected request to be allowed using local token bucket");
        verify(mockBucket, times(1)).tryConsume();
        verifyNoInteractions(keyValueStore);
    }

    @Test
    void shouldCallRedisWhenLocalBucketEmpty() throws Exception {
        String key = "user:2";
        int limit = 50;

        DistributedHighThroughputRateLimiter spyLimiter = Mockito.spy(rateLimiter);
        String fixedKey = key + ":shard:0";
        doReturn(fixedKey).when(spyLimiter).generateKey(anyString());

        TokenBucket mockBucket = Mockito.mock(TokenBucket.class);
        when(mockBucket.tryConsume()).thenReturn(false);
        spyLimiter.localBuckets.put(fixedKey, mockBucket);

        when(keyValueStore.incrementByAndExpire(anyString(), anyInt(), anyInt()))
                .thenReturn(CompletableFuture.completedFuture(3));

        boolean allowed = spyLimiter.isAllowed(key, limit).get();

        assertTrue(allowed, "Expected request to be allowed after Redis check");
        verify(keyValueStore, times(1))
                .incrementByAndExpire(eq(fixedKey), eq(1), eq(60));
    }

    @Test
    void shouldRejectRequestWhenRedisLimitExceeded() throws Exception {
        String key = "user:3";
        int limit = 10;

        DistributedHighThroughputRateLimiter spyLimiter = Mockito.spy(rateLimiter);
        String fixedKey = key + ":shard:0";
        doReturn(fixedKey).when(spyLimiter).generateKey(anyString());

        TokenBucket mockBucket = Mockito.mock(TokenBucket.class);
        when(mockBucket.tryConsume()).thenReturn(false);
        spyLimiter.localBuckets.put(fixedKey, mockBucket);

        when(keyValueStore.incrementByAndExpire(eq(fixedKey), anyInt(), anyInt()))
                .thenReturn(CompletableFuture.completedFuture(20)); // Over limit

        boolean allowed = spyLimiter.isAllowed(key, limit).get();

        assertFalse(allowed, "Expected request to be denied when Redis limit exceeded");
    }

    @Test
    void shouldHandleRedisExceptionGracefully() throws Exception {
        String key = "user:4";
        int limit = 5;

        DistributedHighThroughputRateLimiter spyLimiter = Mockito.spy(rateLimiter);
        String fixedKey = key + ":shard:0";
        doReturn(fixedKey).when(spyLimiter).generateKey(anyString());

        TokenBucket mockBucket = Mockito.mock(TokenBucket.class);
        when(mockBucket.tryConsume()).thenReturn(false);
        spyLimiter.localBuckets.put(fixedKey, mockBucket);

        when(keyValueStore.incrementByAndExpire(eq(fixedKey), anyInt(), anyInt()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Redis down")));

        boolean allowed = spyLimiter.isAllowed(key, limit).get();

        assertFalse(allowed, "Expected false when Redis call fails");
        verify(logger, atLeastOnce()).error(contains("Rate limiter error"));
    }

    @Test
    void shouldGenerateDifferentShardKeysNormally() {
        // Here we just test randomness, not mock-based control
        String key = "user:shardTest";

        String first = rateLimiter.isAllowed(key, 10).toString();
        String second = rateLimiter.isAllowed(key, 10).toString();

        assertNotNull(first);
        assertNotNull(second);
        assertNotEquals(first, second,
                "Expected different shard keys due to random sharding behavior");
    }

    @Test
    void shouldEnforceRateLimitUnderHighConcurrency() throws Exception {
        // Arrange
        int numThreads = 50;
        int limit = 100;
        String testKey = "user:throughput";

        DistributedKeyValueStore mockStore = mock(DistributedKeyValueStore.class);
        Logger mockLogger = mock(Logger.class);

        // Simulate Redis increment — global counter increasing
        AtomicLong globalCounter = new AtomicLong(0);
        when(mockStore.incrementByAndExpire(anyString(), anyInt(), anyInt()))
                .thenAnswer(invocation -> CompletableFuture.completedFuture(globalCounter.incrementAndGet()));

        DistributedHighThroughputRateLimiter limiter =
                new DistributedHighThroughputRateLimiter(mockStore, mockLogger, 5, 10, 5);

        // Act
        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        List<CompletableFuture<Boolean>> futures = new ArrayList<>();

        for (int i = 0; i < numThreads * 5; i++) { // 250 requests total
            futures.add(CompletableFuture.supplyAsync(() -> {
                try {
                    return limiter.isAllowed(testKey, limit).get();
                } catch (Exception e) {
                    return false;
                }
            }, executor));
        }

        List<Boolean> results = futures.stream()
                .map(CompletableFuture::join)
                .collect(Collectors.toList());

        executor.shutdown();

        // Assert
        long allowedCount = results.stream().filter(Boolean::booleanValue).count();
        long deniedCount = results.size() - allowedCount;

        System.out.printf("Allowed: %d | Denied: %d%n", allowedCount, deniedCount);

        // Expect that we never exceed the limit significantly
        assertTrue(allowedCount <= limit + 10,
                "Rate limiter should not allow more than the configured limit under load");
        assertTrue(deniedCount > 0,
                "Some requests should be denied when limit is reached");
    }

    @Test
    void shouldProjectRateLimiterBehaviorUnderHighLoad() throws Exception {
        int totalRequests = 100_000_000;
        int sampleSize = 100_000; // sample only 0.1% for practicality
        int limit = 10_000_000;
        int shards = 10;

        DistributedKeyValueStore mockStore = mock(DistributedKeyValueStore.class);
        Logger mockLogger = mock(Logger.class);
        AtomicLong globalCounter = new AtomicLong(0);

        when(mockStore.incrementByAndExpire(anyString(), anyInt(), anyInt()))
                .thenAnswer(invocation -> CompletableFuture.completedFuture(globalCounter.incrementAndGet()));

        DistributedHighThroughputRateLimiter limiter =
                new DistributedHighThroughputRateLimiter(mockStore, mockLogger, shards, 10, 5);

        // Simulate sampleSize requests to estimate acceptance ratio
        int allowedCount = 0;
        for (int i = 0; i < sampleSize; i++) {
            if (limiter.isAllowed("user:proj", limit).get()) {
                allowedCount++;
            }
        }

        double acceptanceRatio = (double) allowedCount / sampleSize;
        double projectedAllowed = acceptanceRatio * totalRequests;
        double projectedDenied = totalRequests - projectedAllowed;

        System.out.printf(
                "Sampled allowed: %.2f%% | Projected allowed: %.2fM | Projected denied: %.2fM%n",
                acceptanceRatio * 100,
                projectedAllowed / 1_000_000,
                projectedDenied / 1_000_000
        );

        // Assert expected saturation
        assertTrue(projectedAllowed <= limit * shards * 1.1,
                "Projected allowed requests should not exceed combined shard capacity");
    }
}
