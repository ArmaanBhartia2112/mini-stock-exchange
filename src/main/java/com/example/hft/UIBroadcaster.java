package com.example.hft;

import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Bounded bridge from the matching thread to dashboard clients.
 *
 * <p>Trade recording and depth collection use fixed storage. JSON objects are
 * created only during the 20 FPS STOMP flush, never once per engine event.</p>
 */
@Component
public final class UIBroadcaster implements TradeListener, LatencyRecorder {
    private static final int DEPTH_LEVELS = 10;
    private static final int TAPE_SIZE = 20;
    private static final String MARKET_TOPIC = "/topic/market-data";

    private final SimpMessagingTemplate messagingTemplate;
    private final long[] bidPrices = new long[DEPTH_LEVELS];
    private final long[] bidQuantities = new long[DEPTH_LEVELS];
    private final long[] askPrices = new long[DEPTH_LEVELS];
    private final long[] askQuantities = new long[DEPTH_LEVELS];
    private final TradeSlot[] tape = new TradeSlot[TAPE_SIZE];

    private volatile OrderBook orderBook;
    private volatile MatchingEnginePipeline pipeline;
    private volatile long publishedTradeSequence = -1L;
    private long nextTradeSequence;
    private long accumulatedLatencyNanos;
    private volatile long latencySampleCount;
    private long previousLatencyNanos;
    private long previousLatencySampleCount;
    private long previousProcessedCount;
    private long previousFlushNanos = System.nanoTime();

    public UIBroadcaster(SimpMessagingTemplate messagingTemplate) {
        this.messagingTemplate = messagingTemplate;
        for (int index = 0; index < TAPE_SIZE; index++) {
            tape[index] = new TradeSlot();
        }
    }

    void attach(OrderBook orderBook, MatchingEnginePipeline pipeline) {
        this.orderBook = orderBook;
        this.pipeline = pipeline;
    }

    @Override
    public void onTrade(long aggressorOrderId, Side aggressorSide, long price, long quantity) {
        long sequence = nextTradeSequence++;
        TradeSlot slot = tape[(int) (sequence % TAPE_SIZE)];
        slot.orderId = aggressorOrderId;
        slot.side = aggressorSide;
        slot.price = price;
        slot.quantity = quantity;
        slot.sequence = sequence;
        // Volatile release: the scheduled publisher sees fully populated slots.
        publishedTradeSequence = sequence;
    }

    @Override
    public void recordLatency(long latencyNanos) {
        accumulatedLatencyNanos += latencyNanos;
        latencySampleCount++;
    }

    @Scheduled(fixedRate = 50)
    public void flushSnapshot() {
        OrderBook currentBook = orderBook;
        MatchingEnginePipeline currentPipeline = pipeline;
        if (currentBook == null || currentPipeline == null) {
            return;
        }

        int bidCount = currentBook.copyTopBids(bidPrices, bidQuantities);
        int askCount = currentBook.copyTopAsks(askPrices, askQuantities);
        long now = System.nanoTime();
        long matchingSequence = currentPipeline.matchingSequence();
        long processedCount = matchingSequence + 1L;
        long elapsedNanos = now - previousFlushNanos;
        double throughput = elapsedNanos <= 0L
                ? 0.0d
                : (processedCount - previousProcessedCount) * 1_000_000_000.0d / elapsedNanos;

        long sampleCount = latencySampleCount;
        long totalLatency = accumulatedLatencyNanos;
        long sampleDelta = sampleCount - previousLatencySampleCount;
        double averageLatencyMicros = sampleDelta <= 0L
                ? 0.0d
                : (totalLatency - previousLatencyNanos) / (double) sampleDelta / 1_000.0d;

        long capacity = currentPipeline.ringBuffer().getBufferSize();
        double utilization = (capacity - currentPipeline.ringBuffer().remainingCapacity()) * 100.0d / capacity;

        messagingTemplate.convertAndSend(MARKET_TOPIC, new MarketSnapshot(
                levels(bidPrices, bidQuantities, bidCount),
                levels(askPrices, askQuantities, askCount),
                recentTrades(System.currentTimeMillis()),
                new EngineTelemetry(throughput, averageLatencyMicros, utilization, processedCount)));

        previousFlushNanos = now;
        previousProcessedCount = processedCount;
        previousLatencyNanos = totalLatency;
        previousLatencySampleCount = sampleCount;
    }

    private List<DepthLevel> levels(long[] prices, long[] quantities, int count) {
        List<DepthLevel> levels = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            levels.add(new DepthLevel(prices[index], quantities[index]));
        }
        return levels;
    }

    private List<TradeView> recentTrades(long snapshotTimestampMillis) {
        long newest = publishedTradeSequence;
        if (newest < 0L) {
            return List.of();
        }

        long oldest = Math.max(0L, newest - TAPE_SIZE + 1L);
        List<TradeView> trades = new ArrayList<>((int) (newest - oldest + 1L));
        for (long sequence = oldest; sequence <= newest; sequence++) {
            TradeSlot slot = tape[(int) (sequence % TAPE_SIZE)];
            long observedSequence = slot.sequence;
            if (observedSequence != sequence) {
                continue;
            }
            long orderId = slot.orderId;
            Side side = slot.side;
            long price = slot.price;
            long quantity = slot.quantity;
            if (slot.sequence == observedSequence) {
                trades.add(new TradeView(orderId, side, price, quantity, sequence, snapshotTimestampMillis));
            }
        }
        return trades;
    }

    public record MarketSnapshot(
            List<DepthLevel> bids,
            List<DepthLevel> asks,
            List<TradeView> trades,
            EngineTelemetry telemetry) {
    }

    public record DepthLevel(long price, long quantity) {
    }

    public record TradeView(
            long orderId,
            Side side,
            long price,
            long quantity,
            long sequence,
            long timestampMillis) {
    }

    public record EngineTelemetry(
            double throughputOrdersPerSecond,
            double averageLatencyMicros,
            double ringBufferUtilizationPercent,
            long processedOrders) {
    }

    private static final class TradeSlot {
        private long orderId;
        private long price;
        private long quantity;
        private volatile long sequence = -1L;
        private Side side;
    }
}
