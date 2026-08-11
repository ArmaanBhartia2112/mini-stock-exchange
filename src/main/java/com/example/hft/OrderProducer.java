package com.example.hft;

import com.lmax.disruptor.RingBuffer;

/**
 * A primitive-only publisher for a Disruptor ring buffer.
 *
 * <p>Callers pass primitive order values directly. The producer claims an
 * existing ring-buffer slot, mutates it, and publishes it without allocating an
 * order request or a Disruptor event translator. Concurrent callers require a
 * pipeline configured with {@code ProducerType.MULTI}.</p>
 */
public final class OrderProducer {
    private final RingBuffer<OrderEvent> ringBuffer;

    public OrderProducer(RingBuffer<OrderEvent> ringBuffer) {
        this.ringBuffer = ringBuffer;
    }

    /** Publishes one order and returns its Disruptor sequence for completion tracking. */
    public long publish(long orderId, int symbolId, Side side, long price, long quantity) {
        long sequence = ringBuffer.next();
        OrderEvent event = ringBuffer.get(sequence);
        long publishedAtNanos = (sequence & 1_023L) == 0L ? System.nanoTime() : 0L;
        event.set(orderId, symbolId, side, price, quantity, publishedAtNanos);
        ringBuffer.publish(sequence);
        return sequence;
    }
}
