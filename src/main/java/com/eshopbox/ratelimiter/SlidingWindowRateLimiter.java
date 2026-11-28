package com.eshopbox.ratelimiter;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

public final class SlidingWindowRateLimiter implements RateLimiter {

    private static final long ONE_SECOND_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final int maxRequestsPerSecond;
    private final long[] timestamps;
    private final ReentrantLock lock = new ReentrantLock();

    private int head = 0;
    private int count = 0;

    public SlidingWindowRateLimiter(int maxRequestsPerSecond) {
        if (maxRequestsPerSecond <= 0) {
            throw new IllegalArgumentException(
                    "maxRequestsPerSecond must be > 0, got: " + maxRequestsPerSecond);
        }
        this.maxRequestsPerSecond = maxRequestsPerSecond;
        this.timestamps = new long[maxRequestsPerSecond];
    }

    @Override
    public boolean allowRequest() {
        lock.lock();
        try {
            // Read the clock inside the lock so recorded timestamps stay monotonically ordered
            // in the ring buffer even under thread preemption.
            long now = System.nanoTime();

            if (count < maxRequestsPerSecond) {
                int tail = (head + count) % maxRequestsPerSecond;
                timestamps[tail] = now;
                count++;
                return true;
            }

            // Buffer is full: only the oldest timestamp at `head` needs to be checked.
            // Using subtraction handles negative nanoTime values and wraparound safely.
            if (now - timestamps[head] >= ONE_SECOND_NANOS) {
                timestamps[head] = now;
                head = (head + 1 == maxRequestsPerSecond) ? 0 : head + 1;
                return true;
            }

            return false;
        } finally {
            lock.unlock();
        }
    }

    public int getMaxRequestsPerSecond() {
        return maxRequestsPerSecond;
    }
}
