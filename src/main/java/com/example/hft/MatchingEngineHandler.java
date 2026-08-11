package com.example.hft;

import com.lmax.disruptor.EventHandler;

/** The sole writer to its OrderBook. */
public final class MatchingEngineHandler implements EventHandler<OrderEvent> {
    private final OrderBook orderBook;
    private final TradeListener tradeListener;
    private final LatencyRecorder latencyRecorder;

    public MatchingEngineHandler(OrderBook orderBook) {
        this(orderBook, null, null);
    }

    public MatchingEngineHandler(OrderBook orderBook, TradeListener tradeListener, LatencyRecorder latencyRecorder) {
        this.orderBook = orderBook;
        this.tradeListener = tradeListener;
        this.latencyRecorder = latencyRecorder;
    }

    @Override
    public void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
        orderBook.match(event, tradeListener);
        if (latencyRecorder != null && event.publishedAtNanos() != 0L) {
            latencyRecorder.recordLatency(System.nanoTime() - event.publishedAtNanos());
        }
    }

    public OrderBook orderBook() {
        return orderBook;
    }
}
