# Rate Limiter (`SlidingWindowRateLimiter`)

A thread-safe Java implementation of `boolean allowRequest()` that enforces at most `N` requests per second using a **Sliding Window Log** backed by a fixed-size circular buffer (`long[]`).

## Usage

```java
RateLimiter limiter = new SlidingWindowRateLimiter(10); // max 10 requests per second

if (limiter.allowRequest()) {
    // make external sales-channel API call
} else {
    // reject, retry with backoff, or queue
}
```

## Build

Requires Java 17+ and Maven:

```bash
mvn compile
```

## How It Is Made Safe for Concurrent Threads

1. **Atomic check-evict-record via `ReentrantLock`:**
   Checking whether capacity remains, checking whether the oldest timestamp has expired, and writing the new timestamp must happen as a single atomic transition. Without mutual exclusion, two threads observing `count == N - 1` at the same time would both pass the check and push total requests above `N`. `SlidingWindowRateLimiter` guards the ring buffer (`timestamps`, `head`, `count`) with a `ReentrantLock`.
2. **Reading the clock inside the lock:**
   `System.nanoTime()` is called *after* acquiring `lock`. Reading time before locking would allow a thread that acquires the lock late to insert an older timestamp behind a newer one, corrupting the chronological order of the circular buffer.
3. **Monotonic clock (`System.nanoTime()`):**
   Uses `System.nanoTime()` instead of `System.currentTimeMillis()` so NTP clock adjustments or system wall-clock jumps cannot shrink or stretch the 1-second window. Expiration checks use elapsed difference (`now - timestamps[head] >= windowNanos`), which remains safe even when `nanoTime()` starts negative or wraps around.
4. **Why Sliding Window Log (Ring Buffer) over Fixed Window:**
   - **No boundary bursts:** A fixed per-second counter allows `N` calls at `0.99s` and `N` calls at `1.01s` (`2N` calls within `20ms`), which can trigger external API rate-limit blocks. The sliding window guarantees `<= N` calls in *any* rolling 1-second interval.
   - **$O(1)$ time & zero per-request allocation:** Because the ring buffer has fixed capacity `N` and timestamps are monotonically ordered, `allowRequest()` only inspects `timestamps[head]` in $O(1)$ time with no loops and no object allocations.

## Trade-offs, Assumptions, and Open Questions

- **Single-JVM scope vs. distributed rate limiting:** This implementation protects a single application instance where multiple threads share one `SlidingWindowRateLimiter`. If multiple service instances call the same sales channel concurrently, each instance would need a shared store (e.g., Redis Lua script / atomic sorted set) or its per-instance `N` divided across nodes.
- **Memory footprint for very large `N`:** Preallocating `long[N]` uses `8 * N` bytes (~80 KB for `N = 10,000`), which is negligible for typical external API limits, but would be unsuitable if `N` were in the tens of millions (where a Sliding Window Counter or Token Bucket would use $O(1)$ memory).
- **Per-channel instances:** The prompt describes per-channel limits alongside a single `allowRequest()` API. In production, a `ConcurrentHashMap<String, RateLimiter>` keyed by sales channel (`computeIfAbsent`) can manage one limiter per channel.
- **Non-blocking rejection vs. waiting:** As specified, `allowRequest()` immediately returns `false` when the limit is reached rather than blocking/sleeping the calling thread.
- **Fairness under heavy contention:** Uses a non-fair `ReentrantLock` for higher throughput; if strict FIFO thread ordering under contention were required, `new ReentrantLock(true)` could be used at a throughput cost.
