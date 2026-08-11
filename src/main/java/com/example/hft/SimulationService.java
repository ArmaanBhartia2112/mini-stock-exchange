package com.example.hft;

import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

/** Background primitive workload generator used by the dashboard stress control. */
@Service
public final class SimulationService {
    private static final int SYMBOL_ID = 1;
    private static final int ID_BLOCK_SIZE = 4_096;
    private static final int DEPTH_LEVELS = 10;
    private static final long BEST_BID = 9_999L;
    private static final long NEXT_BEST_BID = 9_998L;
    private static final long BEST_ASK = 10_001L;
    private static final long NEXT_BEST_ASK = 10_002L;
    private static final long LEVEL_QUANTITY = 1_000L;
    private static final long QUOTE_ROTATION_NANOS = 250_000_000L;
    private static final long MAX_ORDERS_PER_SECOND = 500_000L;

    private final OrderProducer orderProducer;
    private final OrderIdSource orderIdSource;
    private final AtomicBoolean running = new AtomicBoolean();

    private volatile long ordersPerSecond = 100_000L;
    private Thread worker;
    private boolean liquiditySeeded;

    public SimulationService(OrderProducer orderProducer, OrderIdSource orderIdSource) {
        this.orderProducer = orderProducer;
        this.orderIdSource = orderIdSource;
    }

    public synchronized SimulationStatus start(long requestedOrdersPerSecond) {
        ordersPerSecond = clampRate(requestedOrdersPerSecond);
        if (running.compareAndSet(false, true)) {
            seedInitialLiquidity();
            worker = new Thread(this::run, "order-simulation-producer");
            worker.setDaemon(true);
            worker.start();
        }
        return status();
    }

    public synchronized SimulationStatus stop() {
        running.set(false);
        return status();
    }

    private void run() {
        long nextDeadline = System.nanoTime();
        long nextQuoteRotation = nextDeadline + QUOTE_ROTATION_NANOS;
        long activeBid = BEST_BID;
        long activeAsk = BEST_ASK;
        boolean widened = false;
        long orderIndex = 0L;
        OrderIdBlock orderIds = new OrderIdBlock(orderIdSource);

        while (running.get()) {
            long now = System.nanoTime();
            if (now >= nextQuoteRotation && (orderIndex & 3L) == 0L) {
                if (widened) {
                    // Restore the best prices. These cannot cross the current book.
                    publish(orderIds, Side.SELL, BEST_ASK, LEVEL_QUANTITY);
                    publish(orderIds, Side.BUY, BEST_BID, LEVEL_QUANTITY);
                    activeAsk = BEST_ASK;
                    activeBid = BEST_BID;
                } else {
                    // Consume each best level completely. The next seeded level becomes best.
                    publish(orderIds, Side.BUY, BEST_ASK, LEVEL_QUANTITY);
                    publish(orderIds, Side.SELL, BEST_BID, LEVEL_QUANTITY);
                    activeAsk = NEXT_BEST_ASK;
                    activeBid = NEXT_BEST_BID;
                }
                widened = !widened;
                nextQuoteRotation = now + QUOTE_ROTATION_NANOS;
            }

            rotateTopLevel(orderIds, orderIndex++ & 3L, activeBid, activeAsk);
            long intervalNanos = 1_000_000_000L / ordersPerSecond;
            nextDeadline += intervalNanos;
            long remainingNanos = nextDeadline - System.nanoTime();
            if (remainingNanos > 50_000L) {
                LockSupport.parkNanos(remainingNanos);
            } else if (remainingNanos > 0L) {
                Thread.onSpinWait();
            }
        }
    }

    /**
     * Four orders replace both top levels without growing the resting-order
     * count: consume a full level, then replace it at the same price.
     */
    private void rotateTopLevel(OrderIdBlock orderIds, long phase, long activeBid, long activeAsk) {
        switch ((int) phase) {
            case 0 -> publish(orderIds, Side.BUY, activeAsk, LEVEL_QUANTITY);
            case 1 -> publish(orderIds, Side.SELL, activeAsk, LEVEL_QUANTITY);
            case 2 -> publish(orderIds, Side.SELL, activeBid, LEVEL_QUANTITY);
            default -> publish(orderIds, Side.BUY, activeBid, LEVEL_QUANTITY);
        }
    }

    private void seedInitialLiquidity() {
        if (liquiditySeeded) {
            return;
        }

        for (int level = 0; level < DEPTH_LEVELS; level++) {
            publish(orderIdSource.next(), Side.BUY, BEST_BID - level, LEVEL_QUANTITY);
            publish(orderIdSource.next(), Side.SELL, BEST_ASK + level, LEVEL_QUANTITY);
        }
        liquiditySeeded = true;
    }

    private void publish(OrderIdBlock orderIds, Side side, long price, long quantity) {
        publish(orderIds.next(), side, price, quantity);
    }

    private void publish(long orderId, Side side, long price, long quantity) {
        orderProducer.publish(orderId, SYMBOL_ID, side, price, quantity);
    }

    private long clampRate(long rate) {
        return Math.max(100L, Math.min(MAX_ORDERS_PER_SECOND, rate));
    }

    private SimulationStatus status() {
        return new SimulationStatus(running.get(), ordersPerSecond);
    }

    private static final class OrderIdBlock {
        private final OrderIdSource orderIdSource;
        private long nextOrderId;
        private int remaining;

        private OrderIdBlock(OrderIdSource orderIdSource) {
            this.orderIdSource = orderIdSource;
        }

        private long next() {
            if (remaining == 0) {
                nextOrderId = orderIdSource.reserve(ID_BLOCK_SIZE);
                remaining = ID_BLOCK_SIZE;
            }
            remaining--;
            return nextOrderId++;
        }
    }
}
