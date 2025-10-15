# Distributed High-Throughput Rate Limiter

This project implements a **high-throughput, distributed rate limiter** in Java, combining **local token buckets** with **Redis-based sharding** for scalable and efficient rate limiting.

---

## 🧩 Overview

The `DistributedHighThroughputRateLimiter` reduces load on Redis by maintaining **local token buckets** per key shard.  
When a local bucket runs out, it fetches a batch of tokens from Redis — instead of calling Redis for every single request.

This approach ensures:
- ⚡ **High throughput** with low latency
- 🧠 **Hot key avoidance** via sharded Redis keys
- 🧱 **Thread safety** in multi-threaded environments
- ☁️ **Scalability** across distributed systems

---

## 🧠 Architecture

### Components

| Component | Responsibility |
|------------|----------------|
| `DistributedHighThroughputRateLimiter` | Main service controlling rate limiting logic |
| `TokenBucket` | Local, thread-safe bucket handling fast-path requests |
| `DistributedKeyValueStore` | Redis (or similar) integration for global counters |
| `Logger` | Application logging interface |

---


---

## ⚙️ How It Works

1. Each incoming request calls `isAllowed(key, limit)`.
2. The limiter generates a **sharded key** to distribute load across Redis nodes.
3. It tries to **consume from a local TokenBucket** (in-memory).
4. If the local bucket is empty, it **refills a batch of tokens from Redis** via `incrementByAndExpire`.
5. The Redis counter has a **TTL of 60 seconds** to prevent stale keys.
6. The result is returned asynchronously using `CompletableFuture`.

---

## 🧱 Thread Safety

- The `TokenBucket` class uses `synchronized` methods to ensure **atomic access** to token consumption and refill.
- Memory visibility is guaranteed by Java’s intrinsic lock semantics.
- The limiter’s `ConcurrentHashMap` safely handles bucket storage across threads.

---

## 🧩 Token Bucket Implementation

```java
public class TokenBucket {
    private final int capacity;
    private final int refillRatePerSecond;
    private int tokens;
    private long lastRefillTimestamp;

    public TokenBucket(int capacity, int refillRatePerSecond) {
        this.capacity = capacity;
        this.refillRatePerSecond = refillRatePerSecond;
        this.tokens = capacity;
        this.lastRefillTimestamp = Instant.now().getEpochSecond();
    }

    public synchronized boolean tryConsume() {
        refill();
        if (tokens > 0) {
            tokens--;
            return true;
        }
        return false;
    }

    private void refill() {
        long now = Instant.now().getEpochSecond();
        long elapsed = now - lastRefillTimestamp;
        if (elapsed > 0) {
            int refillTokens = (int) (elapsed * refillRatePerSecond);
            tokens = Math.min(capacity, tokens + refillTokens);
            lastRefillTimestamp = now;
        }
    }
}
```

---

## 🔢 Sharding Logic

Each key is distributed across a set number of shards to avoid Redis hot spots:

```java
String generateKey(String key) {
    int shardId = ThreadLocalRandom.current().nextInt(numShards);
    return key + ":shard:" + shardId;
}
```

This ensures even distribution across Redis nodes.

---

## 🚀 Example Usage

```java
DistributedHighThroughputRateLimiter limiter =
        new DistributedHighThroughputRateLimiter(redisStore, logger, 10, 100, 5);

CompletableFuture<Boolean> allowed = limiter.isAllowed("user:123", 100);

allowed.thenAccept(isAllowed -> {
    if (isAllowed) {
        System.out.println("Request permitted");
    } else {
        System.out.println("Rate limit exceeded");
    }
});
```

---

## 🧪 Testing

A dedicated test suite verifies both **concurrent behavior** and **Redis interaction**.

Example test snippet:

```java
@Test
void shouldAllowRequestWhenLocalBucketHasTokens() throws Exception {
    TokenBucket mockBucket = mock(TokenBucket.class);
    when(mockBucket.tryConsume()).thenReturn(true);

    rateLimiter.localBuckets.put("user:1:shard:1", mockBucket);

    boolean allowed = rateLimiter.isAllowed("user:1", 10).get();

    assertTrue(allowed);
}
```

---

## 🧰 Technologies Used

- **Java 17+**
- **Spring Framework**
- **Redis / KeyValueStore abstraction**
- **Mockito / JUnit 5**
- **CompletableFuture** for async flow

---

## 📈 Benefits

✅ **Reduced Redis load** (local caching via TokenBucket)  
✅ **Even load distribution** (sharding)  
✅ **Thread-safe & non-blocking** (async CompletableFuture)  
✅ **Graceful degradation** on Redis errors

---

## 🧭 Future Improvements

- Support **dynamic rate configurations per key**
- Add **Prometheus metrics** for token consumption
- Introduce **adaptive refill logic** for bursty workloads
- Allow **pluggable backends** (e.g., Hazelcast, Memcached)

---

## 🧾 License

This project is released under the MIT License.
