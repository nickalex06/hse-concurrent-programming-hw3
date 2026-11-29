package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(10)
class MetricsContractTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void invalidRegistrationLeavesRegistryEmpty() {
        var invalidTags = new HashMap<String, String>();
        invalidTags.put("route", null);
        assertThrows(NullPointerException.class, () -> registry.gauge("0invalid", invalidTags));
        assertThrows(NullPointerException.class, () -> registry.timer("0invalid", Map.of(), (long[]) null));
        assertThrows(NullPointerException.class, () -> registry.onRegistration(null));
        assertThrows(IllegalArgumentException.class, () -> registry.counter("requests", Map.of()));
        assertThrows(IllegalArgumentException.class, () -> registry.timer("latency", Map.of(), 1));
        for (String suffix : List.of("_total", "_seconds", "_bucket", "_count", "_sum")) {
            assertThrows(IllegalArgumentException.class, () -> registry.gauge("queue" + suffix, Map.of()));
        }
        for (long[] bounds : List.of(new long[0], new long[21], new long[]{-1}, new long[]{2, 1}, new long[]{1, 1})) {
            assertThrows(IllegalArgumentException.class, () -> registry.timer("latency_seconds", Map.of(), bounds));
        }
        assertEquals("", registry.scrape());
    }

    @Test
    void concurrentFirstTimersAgreeOnOneSetOfBounds() throws Exception {
        var start = new CountDownLatch(1);
        var calls = new ArrayList<Future<Boolean>>();
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 12; i++) {
                int index = i;
                calls.add(pool.submit(() -> {
                    start.await();
                    try {
                        registry.timer("latency_seconds", Map.of("worker", Integer.toString(index)), index % 2);
                        return true;
                    } catch (IllegalArgumentException conflict) {
                        return false;
                    }
                }));
            }
            start.countDown();
            boolean evenWon = calls.getFirst().get();
            for (int i = 0; i < calls.size(); i++) {
                assertEquals(i % 2 == 0 ? evenWon : !evenWon, calls.get(i).get());
            }
        }
        assertEquals(6, notifications.get());
        assertEquals(6, registry.scrape().lines().filter(line -> line.startsWith("latency_seconds_count")).count());
    }

    @Test
    void snapshotAndScrapeStayConsistentDuringWrites() throws Exception {
        Timer timer = registry.timer("latency_seconds", Map.of(), 0, 2);
        registry.gauge("queue", Map.of());
        var start = new CountDownLatch(1);
        var writers = new ArrayList<Future<?>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int thread = 0; thread < 4; thread++) {
                int worker = thread;
                writers.add(pool.submit(() -> {
                    start.await();
                    for (int i = 0; i < 2000; i++) {
                        timer.record(2);
                        if (i % 100 == 0) {
                            registry.gauge("jobs", Map.of("id", worker + "_" + i));
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            for (int i = 0; i < 150; i++) {
                TimerSnapshot snapshot = timer.snapshot();
                long count = snapshot.count();
                assertEquals(2 * count, snapshot.totalNanos());
                assertEquals(count == 0 ? 0 : 2, snapshot.maxNanos());
                assertEquals(List.of(0L, count, count), snapshot.cumulativeBuckets());

                var lines = registry.scrape().lines().toList();
                String countLine = lines.stream().filter(line -> line.startsWith("latency_seconds_count "))
                        .findFirst().orElseThrow();
                String exported = countLine.substring("latency_seconds_count ".length());
                assertTrue(lines.contains("latency_seconds_bucket{le=\"+Inf\"} " + exported));
                assertTrue(lines.contains("latency_seconds_bucket{le=\"0.000000002\"} " + exported));
                String seconds = BigDecimal.valueOf(2 * Long.parseLong(exported), 9)
                        .stripTrailingZeros().toPlainString();
                assertTrue(lines.contains("latency_seconds_sum " + seconds));
                assertTrue(lines.contains("queue 0"));
            }
            for (var writer : writers) {
                writer.get();
            }
        }
        assertEquals(new TimerSnapshot(8000, 16000, 2, List.of(0L, 8000L, 8000L)), timer.snapshot());
        assertEquals(80, registry.scrape().lines().filter(line -> line.startsWith("jobs{")).count());
    }

    @Test
    void publishedCounterIsUsableWhileItsListenerIsRunning() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        registry.onRegistration((id, type) -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        });
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> registry.counter("hits_total", Map.of()));
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                var other = pool.submit(() -> {
                    registry.counter("hits_total", Map.of()).increment();
                    return registry.scrape();
                });
                assertEquals("# TYPE hits_total counter\nhits_total 1\n", other.get(3, TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
            assertEquals(1, first.get().count());
        }
    }

    @Test
    void closingSubscriptionDuringDeliveryKeepsCurrentNotification() {
        var calls = new ArrayList<String>();
        Registration[] handles = new Registration[2];
        for (int i = 0; i < handles.length; i++) {
            int other = 1 - i;
            handles[i] = registry.onRegistration((id, type) -> {
                calls.add(id.name());
                if (id.name().equals("first")) {
                    handles[other].close();
                    handles[other].close();
                    registry.gauge("nested", Map.of());
                }
                throw new IllegalStateException();
            });
        }
        registry.gauge("first", Map.of());
        registry.gauge("first", Map.of());
        registry.gauge("after_close", Map.of());
        assertEquals(List.of("first", "nested", "first"), calls);
    }

    @Test
    void scrapePreservesNanosecondPrecisionAtLongMaxValue() {
        Timer timer = registry.timer("large_seconds", Map.of(), 1, Long.MAX_VALUE);
        timer.record(Long.MAX_VALUE);
        assertEquals("""
                # TYPE large_seconds histogram
                large_seconds_bucket{le="0.000000001"} 0
                large_seconds_bucket{le="9223372036.854775807"} 1
                large_seconds_bucket{le="+Inf"} 1
                large_seconds_count 1
                large_seconds_sum 9223372036.854775807
                """, registry.scrape());
    }
}
