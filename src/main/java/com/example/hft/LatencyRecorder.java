package com.example.hft;

/** Receives sampled ingress-to-match latency measurements. */
public interface LatencyRecorder {
    void recordLatency(long latencyNanos);
}
