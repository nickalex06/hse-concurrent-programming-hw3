package edu.hse.concurrency.metrics;

import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public class MetricsRegistryImpl implements MetricsRegistry {

    private final Map<String, Family> families = new ConcurrentHashMap<>();
    private final Object registrationLock = new Object();
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("Counter name must end with _total");
        }
        return (Counter) register(id, MetricType.COUNTER, null);
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (name.endsWith("_total") || name.endsWith("_seconds") || name.endsWith("_bucket")
                || name.endsWith("_count") || name.endsWith("_sum")) {
            throw new IllegalArgumentException("Reserved gauge name: " + name);
        }
        return (Gauge) register(id, MetricType.GAUGE, null);
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("Timer name must end with _seconds");
        }
        if (upperBoundsNanos.length < 1 || upperBoundsNanos.length > 20) {
            throw new IllegalArgumentException("Expected 1 to 20 timer bounds");
        }
        long[] bounds = upperBoundsNanos.clone();
        long previous = -1;
        for (long bound : bounds) {
            if (bound <= previous) {
                throw new IllegalArgumentException("Timer bounds must be nonnegative and strictly increasing");
            }
            previous = bound;
        }
        return (Timer) register(id, MetricType.TIMER, bounds);
    }

    private Object register(MetricId id, MetricType type, long[] bounds) {
        Object metric;
        synchronized (registrationLock) {
            Family family = families.get(id.name());
            boolean newFamily = family == null;
            if (newFamily) {
                family = new Family(type, bounds);
            } else if (!Arrays.equals(family.bounds, bounds)) {
                throw new IllegalArgumentException("Conflicting timer bounds for " + id.name());
            }
            metric = family.series.get(id.tags());
            if (metric != null) {
                return metric;
            }
            metric = switch (type) {
                case COUNTER -> new CounterValue();
                case GAUGE -> new GaugeValue();
                case TIMER -> new HistogramTimer(family.bounds);
            };
            family.series.put(id.tags(), metric);
            if (newFamily) {
                families.put(id.name(), family);
            }
        }
        for (Subscription subscription : subscriptions) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
            }
        }
        return metric;
    }

    @Override
    public String scrape() {
        var output = new StringBuilder();
        families.forEach((name, family) -> PrometheusText.appendFamily(
                output, name, family.type, family.bounds, family.series));
        return output.toString();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        var subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
        subscriptions.add(subscription);
        return subscription;
    }

    private final class Subscription implements Registration {
        private final RegistrationListener listener;

        private Subscription(RegistrationListener listener) {
            this.listener = listener;
        }

        @Override
        public void close() {
            subscriptions.remove(this);
        }
    }

    private static final class Family {
        private final MetricType type;
        private final long[] bounds;
        private final Map<Map<String, String>, Object> series = new ConcurrentHashMap<>();

        private Family(MetricType type, long[] bounds) {
            this.type = type;
            this.bounds = bounds;
        }
    }

    private static final class CounterValue implements Counter {
        private final LongAdder value = new LongAdder();

        @Override
        public void increment() {
            value.increment();
        }

        @Override
        public long count() {
            return value.sum();
        }
    }

    private static final class GaugeValue implements Gauge {
        private final AtomicLong value = new AtomicLong();

        @Override
        public void set(long value) {
            this.value.set(value);
        }

        @Override
        public long get() {
            return value.get();
        }
    }
}
