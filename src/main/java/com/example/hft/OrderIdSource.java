package com.example.hft;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/** Globally unique order IDs for the web ingress paths. */
@Component
public final class OrderIdSource {
    private final AtomicLong nextOrderId = new AtomicLong();

    public long next() {
        return nextOrderId.incrementAndGet();
    }

    /** Reserves a contiguous block and returns its first ID. */
    public long reserve(int size) {
        return nextOrderId.getAndAdd(size) + 1L;
    }
}
