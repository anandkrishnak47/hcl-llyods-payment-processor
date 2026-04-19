package com.payments.processing.model;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class PaymentMetrics {
    private final AtomicLong processed = new AtomicLong();
    private final AtomicLong held      = new AtomicLong();
    private final AtomicLong rejected  = new AtomicLong();
    private final AtomicLong totalMs   = new AtomicLong();
    private final AtomicLong count     = new AtomicLong();

    public void record(String status, long ms) {
        switch (status) {
            case "PROCESSED" -> processed.incrementAndGet();
            case "HELD"      -> held.incrementAndGet();
            case "REJECTED"  -> rejected.incrementAndGet();
        }
        totalMs.addAndGet(ms);
        count.incrementAndGet();
    }

    public Map<String, Object> summary() {
        long c = count.get();
        return Map.of(
                "totalProcessed",    processed.get(),
                "totalHeld",         held.get(),
                "totalRejected",     rejected.get(),
                "avgProcessingTimeMs", c == 0 ? 0 : totalMs.get() / c
        );
    }
}
