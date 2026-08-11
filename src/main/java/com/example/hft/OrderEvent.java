package com.example.hft;

/**
 * Mutable message stored in a Disruptor ring-buffer slot.
 *
 * <p>Instances are created only while the ring buffer is initialized. Producers
 * populate a claimed slot and consumers must process its values before the slot
 * is released for reuse. This class deliberately has no boxed fields, Strings,
 * timestamps, or allocation-producing helpers on its hot path.</p>
 */
public final class OrderEvent {
    private long orderId;
    private long price;
    private long quantity;
    private long publishedAtNanos;
    private int symbolId;
    private Side side;

    public long orderId() {
        return orderId;
    }

    public long price() {
        return price;
    }

    public long quantity() {
        return quantity;
    }

    public int symbolId() {
        return symbolId;
    }

    public long publishedAtNanos() {
        return publishedAtNanos;
    }

    public Side side() {
        return side;
    }

    /** Populate this already-allocated ring-buffer event. */
    public void set(long orderId, int symbolId, Side side, long price, long quantity) {
        set(orderId, symbolId, side, price, quantity, 0L);
    }

    /** Populate this event and optionally attach a sampled ingress timestamp. */
    public void set(long orderId, int symbolId, Side side, long price, long quantity, long publishedAtNanos) {
        this.orderId = orderId;
        this.symbolId = symbolId;
        this.side = side;
        this.price = price;
        this.quantity = quantity;
        this.publishedAtNanos = publishedAtNanos;
    }

    /** Reset before a slot is reused; performs no allocation. */
    public void clear() {
        orderId = 0L;
        symbolId = 0;
        side = null;
        price = 0L;
        quantity = 0L;
        publishedAtNanos = 0L;
    }
}
