package com.example.hft;

/**
 * End-to-end timing harness for the producer, journal, and matcher pipeline.
 *
 * <p>This intentionally uses a fixed primitive workload instead of allocating
 * request objects. It reports aggregate end-to-end elapsed time and throughput
 * for one million orders after a warm-up phase. For statistically rigorous
 * per-order latency percentiles, use JMH with the same primitive producer API.</p>
 */
public final class MatchingEngineBenchmark {
    private static final int SYMBOL_ID = 1;
    private static final int RING_BUFFER_SIZE = 65_536;
    private static final int MAX_RESTING_ORDERS = 65_536;
    private static final int WARMUP_ORDERS = 200_000;
    private static final int MEASURED_ORDERS = 1_000_000;
    private static final long PRICE = 10_000L;
    private static final long QUANTITY = 1L;

    private MatchingEngineBenchmark() {
    }

    public static void main(String[] args) {
        OrderBook orderBook = new OrderBook(SYMBOL_ID, MAX_RESTING_ORDERS);

        try (MatchingEnginePipeline pipeline = new MatchingEnginePipeline(RING_BUFFER_SIZE, orderBook)) {
            pipeline.start();
            OrderProducer producer = new OrderProducer(pipeline.ringBuffer());

            long warmupSequence = publishAlternatingCrosses(producer, 1L, WARMUP_ORDERS);
            pipeline.awaitCompletion(warmupSequence);

            long startedAt = System.nanoTime();
            long measuredSequence = publishAlternatingCrosses(
                    producer, WARMUP_ORDERS + 1L, MEASURED_ORDERS);
            pipeline.awaitCompletion(measuredSequence);
            long elapsedNanos = System.nanoTime() - startedAt;

            report(elapsedNanos, orderBook, pipeline.journalHandler());
        }
    }

    private static long publishAlternatingCrosses(OrderProducer producer, long firstOrderId, int orderCount) {
        long sequence = -1L;
        long orderId = firstOrderId;
        for (int index = 0; index < orderCount; index++, orderId++) {
            Side side = (index & 1) == 0 ? Side.BUY : Side.SELL;
            sequence = producer.publish(orderId, SYMBOL_ID, side, PRICE, QUANTITY);
        }
        return sequence;
    }

    private static void report(long elapsedNanos, OrderBook orderBook, JournalHandler journalHandler) {
        double averageNanos = (double) elapsedNanos / MEASURED_ORDERS;
        double ordersPerSecond = (double) MEASURED_ORDERS * 1_000_000_000.0d / elapsedNanos;

        // Reporting occurs after measurement, so its allocations are irrelevant.
        System.out.printf("Processed %,d orders in %,d ns%n", MEASURED_ORDERS, elapsedNanos);
        System.out.printf("Amortized end-to-end time: %.2f ns/order%n", averageNanos);
        System.out.printf("Throughput: %,.0f orders/second%n", ordersPerSecond);
        System.out.printf("Journaled events: %,d; executions: %,d; rejects: %,d%n",
                journalHandler.journaledEvents(),
                orderBook.executedQuantity(),
                orderBook.rejectedOrderCount());
    }
}
