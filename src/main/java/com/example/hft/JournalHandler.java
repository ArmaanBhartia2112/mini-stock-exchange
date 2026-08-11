package com.example.hft;

import com.lmax.disruptor.EventHandler;

/**
 * Allocation-free stand-in for an append-only journal writer.
 *
 * <p>A production handler would encode these primitive fields into a preallocated
 * byte buffer and issue batched writes. This implementation instead retains a
 * rolling checksum, allowing the pipeline to exercise the same consumer shape
 * without disk-I/O noise in latency measurements.</p>
 */
public final class JournalHandler implements EventHandler<OrderEvent> {
    private long journaledEvents;
    private long checksum;

    @Override
    public void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
        int sideCode = event.side() == null ? -1 : event.side().ordinal();
        long record = event.orderId();
        record = Long.rotateLeft(record, 13) ^ event.price();
        record = Long.rotateLeft(record, 11) ^ event.quantity();
        record = Long.rotateLeft(record, 7) ^ event.symbolId();
        checksum = Long.rotateLeft(checksum, 5) ^ record ^ sideCode ^ sequence;
        journaledEvents++;
    }

    public long journaledEvents() {
        return journaledEvents;
    }

    public long checksum() {
        return checksum;
    }
}
