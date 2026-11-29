package edu.hse.concurrency.metrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

final class HistogramTimer implements Timer {

    private final long[] bounds;
    private final AtomicReference<TimerSnapshot> state;

    HistogramTimer(long[] bounds) {
        this.bounds = bounds;
        state = new AtomicReference<>(new TimerSnapshot(0, 0, 0, Collections.nCopies(bounds.length + 1, 0L)));
    }

    @Override
    public void record(long nanos) {
        if (nanos < 0) {
            throw new IllegalArgumentException("Negative duration: " + nanos);
        }
        state.updateAndGet(previous -> {
            var buckets = new ArrayList<>(previous.cumulativeBuckets());
            for (int i = 0; i < bounds.length; i++) {
                if (nanos <= bounds[i]) {
                    buckets.set(i, buckets.get(i) + 1);
                }
            }
            long count = previous.count() + 1;
            buckets.set(bounds.length, count);
            return new TimerSnapshot(count, previous.totalNanos() + nanos,
                    Math.max(previous.maxNanos(), nanos), buckets);
        });
    }

    @Override
    public TimerSnapshot snapshot() {
        return state.get();
    }
}
