package com.example.hft;

import com.lmax.disruptor.BusySpinWaitStrategy;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;

import java.util.concurrent.ThreadFactory;

/**
 * Configures the single-producer Disruptor and its two independent consumers.
 *
 * <p>Journaling and matching receive each event in parallel. Their consumer
 * sequences are both registered as ring-buffer gating sequences, therefore the
 * producer cannot reuse a slot until both handlers have advanced past it.</p>
 */
public final class MatchingEnginePipeline implements AutoCloseable {
    private final Disruptor<OrderEvent> disruptor;
    private final RingBuffer<OrderEvent> ringBuffer;
    private final JournalHandler journalHandler;
    private final MatchingEngineHandler matchingHandler;

    public MatchingEnginePipeline(int ringBufferSize, OrderBook orderBook) {
        this(ringBufferSize, orderBook, null, null, ProducerType.SINGLE);
    }

    public MatchingEnginePipeline(
            int ringBufferSize,
            OrderBook orderBook,
            TradeListener tradeListener,
            LatencyRecorder latencyRecorder,
            ProducerType producerType) {
        if (!isPowerOfTwo(ringBufferSize)) {
            throw new IllegalArgumentException("ringBufferSize must be a positive power of two");
        }

        journalHandler = new JournalHandler();
        matchingHandler = new MatchingEngineHandler(orderBook, tradeListener, latencyRecorder);
        ThreadFactory threadFactory = new PipelineThreadFactory();

        disruptor = new Disruptor<>(
                new OrderEventFactory(),
                ringBufferSize,
                threadFactory,
                producerType,
                new BusySpinWaitStrategy());

        // Parallel consumers: neither handler depends on the other.
        disruptor.handleEventsWith(journalHandler, matchingHandler);
        ringBuffer = disruptor.getRingBuffer();
    }

    public void start() {
        disruptor.start();
    }

    public RingBuffer<OrderEvent> ringBuffer() {
        return ringBuffer;
    }

    public JournalHandler journalHandler() {
        return journalHandler;
    }

    public MatchingEngineHandler matchingHandler() {
        return matchingHandler;
    }

    /** Last sequence completed by the matching consumer, or -1 before processing starts. */
    public long matchingSequence() {
        return disruptor.getSequenceValueFor(matchingHandler);
    }

    /**
     * Spins until both parallel consumers have completed {@code sequence}.
     * This is intended for controlled shutdown and benchmark measurement, not a
     * request/response path.
     */
    public void awaitCompletion(long sequence) {
        while (disruptor.getSequenceValueFor(journalHandler) < sequence
                || disruptor.getSequenceValueFor(matchingHandler) < sequence) {
            Thread.onSpinWait();
        }
    }

    @Override
    public void close() {
        disruptor.shutdown();
    }

    private static boolean isPowerOfTwo(int value) {
        return value > 0 && (value & (value - 1)) == 0;
    }

    private static final class PipelineThreadFactory implements ThreadFactory {
        private int nextThreadId;

        @Override
        public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, "matching-engine-consumer-" + nextThreadId++);
            thread.setDaemon(true);
            return thread;
        }
    }
}
