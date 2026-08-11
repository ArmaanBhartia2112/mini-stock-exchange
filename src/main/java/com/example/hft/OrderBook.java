package com.example.hft;

/**
 * A bounded, single-writer limit-order book for one symbol.
 *
 * <p>All order and heap storage is allocated by the constructor. The matching
 * path only mutates those preallocated objects. The custom heaps also allow a
 * non-mutating, allocation-free scan for the UI's top-of-book snapshot.</p>
 */
public final class OrderBook {
    private final int symbolId;
    private final RestingOrderHeap bids;
    private final RestingOrderHeap asks;
    private final RestingOrder[] freeOrders;

    private int freeOrderCount;
    private long nextSequence;
    private long bidQuantity;
    private long askQuantity;
    private long executedQuantity;
    private long tradeCount;
    private long rejectedOrderCount;
    private long rejectedQuantity;

    public OrderBook(int symbolId, int maxRestingOrders) {
        if (maxRestingOrders <= 0) {
            throw new IllegalArgumentException("maxRestingOrders must be positive");
        }

        this.symbolId = symbolId;
        this.bids = new RestingOrderHeap(maxRestingOrders, true);
        this.asks = new RestingOrderHeap(maxRestingOrders, false);
        this.freeOrders = new RestingOrder[maxRestingOrders];
        this.freeOrderCount = maxRestingOrders;

        for (int index = 0; index < maxRestingOrders; index++) {
            freeOrders[index] = new RestingOrder();
        }
    }

    public void match(OrderEvent incoming) {
        match(incoming, null);
    }

    /**
     * Matches an incoming order. The listener, when present, is called on the
     * matching thread with primitive execution fields; it must never block.
     */
    public void match(OrderEvent incoming, TradeListener tradeListener) {
        if (incoming.symbolId() != symbolId
                || incoming.side() == null
                || incoming.price() <= 0L
                || incoming.quantity() <= 0L) {
            reject(incoming.quantity());
            return;
        }

        if (incoming.side() == Side.BUY) {
            matchBuy(incoming.orderId(), incoming.price(), incoming.quantity(), tradeListener);
        } else {
            matchSell(incoming.orderId(), incoming.price(), incoming.quantity(), tradeListener);
        }
    }

    private void matchBuy(long orderId, long limitPrice, long incomingQuantity, TradeListener tradeListener) {
        long remainingQuantity = incomingQuantity;
        while (remainingQuantity != 0L) {
            RestingOrder bestAsk = asks.peek();
            if (bestAsk == null || limitPrice < bestAsk.price) {
                break;
            }

            long executed = Math.min(remainingQuantity, bestAsk.quantity);
            remainingQuantity -= executed;
            bestAsk.quantity -= executed;
            askQuantity -= executed;
            executedQuantity += executed;
            tradeCount++;
            if (tradeListener != null) {
                tradeListener.onTrade(orderId, Side.BUY, bestAsk.price, executed);
            }

            if (bestAsk.quantity == 0L) {
                asks.poll();
                release(bestAsk);
            }
        }

        if (remainingQuantity != 0L) {
            rest(orderId, Side.BUY, limitPrice, remainingQuantity);
        }
    }

    private void matchSell(long orderId, long limitPrice, long incomingQuantity, TradeListener tradeListener) {
        long remainingQuantity = incomingQuantity;
        while (remainingQuantity != 0L) {
            RestingOrder bestBid = bids.peek();
            if (bestBid == null || limitPrice > bestBid.price) {
                break;
            }

            long executed = Math.min(remainingQuantity, bestBid.quantity);
            remainingQuantity -= executed;
            bestBid.quantity -= executed;
            bidQuantity -= executed;
            executedQuantity += executed;
            tradeCount++;
            if (tradeListener != null) {
                tradeListener.onTrade(orderId, Side.SELL, bestBid.price, executed);
            }

            if (bestBid.quantity == 0L) {
                bids.poll();
                release(bestBid);
            }
        }

        if (remainingQuantity != 0L) {
            rest(orderId, Side.SELL, limitPrice, remainingQuantity);
        }
    }

    private void rest(long orderId, Side side, long price, long quantity) {
        if (freeOrderCount == 0) {
            reject(quantity);
            return;
        }

        RestingOrder order = freeOrders[--freeOrderCount];
        order.orderId = orderId;
        order.side = side;
        order.price = price;
        order.quantity = quantity;
        order.sequence = nextSequence++;

        if (side == Side.BUY) {
            bidQuantity += quantity;
            bids.offer(order);
        } else {
            askQuantity += quantity;
            asks.offer(order);
        }
    }

    private void release(RestingOrder order) {
        order.clear();
        freeOrders[freeOrderCount++] = order;
    }

    private void reject(long quantity) {
        rejectedOrderCount++;
        if (quantity > 0L) {
            rejectedQuantity += quantity;
        }
    }

    /** Copies aggregated best-price levels into caller-owned arrays. */
    public int copyTopBids(long[] prices, long[] quantities) {
        return bids.copyTopLevels(prices, quantities);
    }

    /** Copies aggregated best-price levels into caller-owned arrays. */
    public int copyTopAsks(long[] prices, long[] quantities) {
        return asks.copyTopLevels(prices, quantities);
    }

    public int symbolId() { return symbolId; }
    public int bidOrderCount() { return bids.size(); }
    public int askOrderCount() { return asks.size(); }
    public long bidQuantity() { return bidQuantity; }
    public long askQuantity() { return askQuantity; }
    public long executedQuantity() { return executedQuantity; }
    public long tradeCount() { return tradeCount; }
    public long rejectedOrderCount() { return rejectedOrderCount; }
    public long rejectedQuantity() { return rejectedQuantity; }

    private static final class RestingOrderHeap {
        private final RestingOrder[] heap;
        private final boolean bid;
        private volatile int size;

        private RestingOrderHeap(int capacity, boolean bid) {
            this.heap = new RestingOrder[capacity];
            this.bid = bid;
        }

        private RestingOrder peek() {
            return size == 0 ? null : heap[0];
        }

        private int size() {
            return size;
        }

        private void offer(RestingOrder order) {
            int index = size;
            heap[index] = order;
            siftUp(index);
            size = index + 1;
        }

        private RestingOrder poll() {
            int lastIndex = size - 1;
            RestingOrder root = heap[0];
            RestingOrder last = heap[lastIndex];
            heap[lastIndex] = null;
            if (lastIndex != 0) {
                heap[0] = last;
                siftDown(lastIndex);
            }
            size = lastIndex;
            return root;
        }

        private void siftUp(int index) {
            RestingOrder order = heap[index];
            while (index != 0) {
                int parent = (index - 1) >>> 1;
                RestingOrder parentOrder = heap[parent];
                if (!hasPriority(order, parentOrder)) {
                    break;
                }
                heap[index] = parentOrder;
                index = parent;
            }
            heap[index] = order;
        }

        private void siftDown(int lastIndex) {
            RestingOrder order = heap[0];
            int index = 0;
            int half = lastIndex >>> 1;
            while (index < half) {
                int child = (index << 1) + 1;
                int right = child + 1;
                if (right < lastIndex && hasPriority(heap[right], heap[child])) {
                    child = right;
                }
                if (!hasPriority(heap[child], order)) {
                    break;
                }
                heap[index] = heap[child];
                index = child;
            }
            heap[index] = order;
        }

        private boolean hasPriority(RestingOrder left, RestingOrder right) {
            if (left.price != right.price) {
                return bid ? left.price > right.price : left.price < right.price;
            }
            return left.sequence < right.sequence;
        }

        private int copyTopLevels(long[] prices, long[] quantities) {
            int limit = Math.min(prices.length, quantities.length);
            for (int index = 0; index < limit; index++) {
                prices[index] = 0L;
                quantities[index] = 0L;
            }

            int levelCount = 0;
            int currentSize = size;
            for (int index = 0; index < currentSize; index++) {
                RestingOrder order = heap[index];
                if (order == null) {
                    continue;
                }

                int match = 0;
                while (match < levelCount && prices[match] != order.price) {
                    match++;
                }
                if (match < levelCount) {
                    quantities[match] += order.quantity;
                    continue;
                }

                if (levelCount < limit) {
                    int insertionPoint = levelCount;
                    while (insertionPoint > 0 && betterPrice(order.price, prices[insertionPoint - 1])) {
                        prices[insertionPoint] = prices[insertionPoint - 1];
                        quantities[insertionPoint] = quantities[insertionPoint - 1];
                        insertionPoint--;
                    }
                    prices[insertionPoint] = order.price;
                    quantities[insertionPoint] = order.quantity;
                    levelCount++;
                } else if (limit != 0 && betterPrice(order.price, prices[limit - 1])) {
                    int insertionPoint = limit - 1;
                    while (insertionPoint > 0 && betterPrice(order.price, prices[insertionPoint - 1])) {
                        prices[insertionPoint] = prices[insertionPoint - 1];
                        quantities[insertionPoint] = quantities[insertionPoint - 1];
                        insertionPoint--;
                    }
                    prices[insertionPoint] = order.price;
                    quantities[insertionPoint] = order.quantity;
                }
            }
            return levelCount;
        }

        private boolean betterPrice(long left, long right) {
            return bid ? left > right : left < right;
        }
    }

    private static final class RestingOrder {
        private long orderId;
        private long price;
        private long quantity;
        private long sequence;
        private Side side;

        private void clear() {
            orderId = 0L;
            price = 0L;
            quantity = 0L;
            sequence = 0L;
            side = null;
        }
    }
}
