package com.example.hft;

/** Receives executions from the sole matching thread. Implementations must not block. */
public interface TradeListener {
    void onTrade(long aggressorOrderId, Side aggressorSide, long price, long quantity);
}
