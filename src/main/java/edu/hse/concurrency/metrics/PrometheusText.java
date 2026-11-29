package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.Map;
import java.util.StringJoiner;

final class PrometheusText {

    private PrometheusText() {
    }

    static void appendFamily(StringBuilder output, String name, MetricType type, long[] bounds,
                             Map<Map<String, String>, Object> series) {
        String typeName = switch (type) {
            case COUNTER -> "counter";
            case GAUGE -> "gauge";
            case TIMER -> "histogram";
        };
        output.append("# TYPE ").append(name).append(' ').append(typeName).append('\n');
        series.forEach((tags, metric) -> {
            String labels = labels(tags);
            switch (type) {
                case COUNTER -> sample(output, name, labels, Long.toString(((Counter) metric).count()));
                case GAUGE -> sample(output, name, labels, Long.toString(((Gauge) metric).get()));
                case TIMER -> appendTimer(output, name, labels, bounds, ((Timer) metric).snapshot());
            }
        });
    }

    private static void appendTimer(StringBuilder output, String name, String labels,
                                    long[] bounds, TimerSnapshot snapshot) {
        String prefix = labels.isEmpty() ? "" : labels + ",";
        for (int i = 0; i <= bounds.length; i++) {
            String limit = i == bounds.length ? "+Inf" : seconds(bounds[i]);
            sample(output, name + "_bucket", prefix + "le=\"" + limit + "\"",
                    Long.toString(snapshot.cumulativeBuckets().get(i)));
        }
        sample(output, name + "_count", labels, Long.toString(snapshot.count()));
        sample(output, name + "_sum", labels, seconds(snapshot.totalNanos()));
    }

    private static void sample(StringBuilder output, String name, String labels, String value) {
        output.append(name);
        if (!labels.isEmpty()) {
            output.append('{').append(labels).append('}');
        }
        output.append(' ').append(value).append('\n');
    }

    private static String labels(Map<String, String> tags) {
        var labels = new StringJoiner(",");
        tags.forEach((key, value) -> {
            String escaped = value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
            labels.add(key + "=\"" + escaped + "\"");
        });
        return labels.toString();
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }
}
