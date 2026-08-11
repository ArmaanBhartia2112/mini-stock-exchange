package com.example.hft;

import com.lmax.disruptor.EventFactory;

/** Creates each OrderEvent once when the Disruptor ring buffer is initialized. */
public final class OrderEventFactory implements EventFactory<OrderEvent> {
    @Override
    public OrderEvent newInstance() {
        return new OrderEvent();
    }
}
