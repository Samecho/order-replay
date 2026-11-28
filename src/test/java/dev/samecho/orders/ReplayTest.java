package dev.samecho.orders;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;

import static dev.samecho.orders.Event.Kind.PAYMENT;
import static dev.samecho.orders.Event.Kind.REFUND;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplayTest {
    private static final String SOURCE = "events";
    private static final int FIRST = 3_000;
    private static final int TOTAL = 12_000;
    @TempDir Path temp;

    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    void abruptRestartAndEmptyStateReplayMatchDuckDb() throws Exception {
        List<Event> events = workload(TOTAL);
        Map<String, Long> expectedFirst = reconcile(events.subList(0, FIRST));
        Map<String, Long> expectedAll = reconcile(events);
        assertTrue(expectedAll.keySet().stream().anyMatch(key -> key.startsWith("correction|")));
        Path output = Files.createDirectories(Path.of("out"));
        try (var kafka = new KafkaContainer("apache/kafka:4.0.0")
                .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();
            var common = Map.<String, Object>of("bootstrap.servers", bootstrap);
            try (var admin = Admin.create(common)) {
                admin.createTopics(List.of("events", "totals", "replayed", "normal-events", "normal-totals").stream()
                        .map(topic -> new NewTopic(topic, 1, (short) 1)).toList()).all().get(15, TimeUnit.SECONDS);
                Map<String, Object> metrics = new HashMap<>();
                metrics.put("source_events", TOTAL);
                metrics.put("oracle_keys", expectedAll.size());
                metrics.put("correction_keys", expectedAll.keySet().stream().filter(key -> key.startsWith("correction|")).count());
                Path state = temp.resolve("primary");
                produce(common, SOURCE, events.subList(0, FIRST));
                long start = System.nanoTime();
                Process active = start(bootstrap, "primary", state, SOURCE, "totals", output.resolve("primary.log"));
                try {
                    awaitOffset(admin, active, "primary", SOURCE, FIRST);
                    measure(metrics, "initial", start, FIRST);
                    assertEquals(expectedFirst, readTotals(common, "totals"));

                    produce(common, SOURCE, events.subList(FIRST, TOTAL));
                    active.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
                    long resumeAt = offset(admin, "primary", SOURCE);
                    assertTrue(resumeAt >= FIRST && resumeAt < TOTAL, "expected an unfinished input backlog");
                    metrics.put("offset_after_kill", resumeAt);
                    start = System.nanoTime();
                    active = start(bootstrap, "primary", state, SOURCE, "totals", output.resolve("restart.log"));
                    awaitOffset(admin, active, "primary", SOURCE, TOTAL);
                    measure(metrics, "restart", start, TOTAL - resumeAt);
                    assertEquals(expectedAll, readTotals(common, "totals"));
                } finally {
                    stop(active);
                }

                start = System.nanoTime();
                Process replay = start(bootstrap, "fresh-replay", temp.resolve("empty"), SOURCE, "replayed", output.resolve("replay.log"));
                try {
                    awaitOffset(admin, replay, "fresh-replay", SOURCE, TOTAL);
                    measure(metrics, "replay", start, TOTAL);
                    assertEquals(expectedAll, readTotals(common, "replayed"));
                } finally {
                    stop(replay);
                }
                String normalSource = "normal-events";
                produce(common, normalSource, events.subList(0, FIRST));
                Process normal = start(bootstrap, "normal", temp.resolve("normal"), normalSource,
                        "normal-totals", output.resolve("normal.log"));
                try {
                    awaitOffset(admin, normal, "normal", normalSource, FIRST);
                    assertEquals(expectedFirst, readTotals(common, "normal-totals"));
                    start = System.nanoTime();
                    produce(common, normalSource, events.subList(FIRST, TOTAL));
                    awaitOffset(admin, normal, "normal", normalSource, TOTAL);
                    measure(metrics, "normal_tail", start, TOTAL - FIRST);
                    assertEquals(expectedAll, readTotals(common, "normal-totals"));
                } finally {
                    stop(normal);
                }
                new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(output.resolve("results.json").toFile(), metrics);
            }
        }
    }

    private static List<Event> workload(int count) {
        var rng = new Random(54);
        var events = new ArrayList<Event>();
        for (int i = 0; i < count; i++) {
            if (i > 0 && rng.nextInt(7) == 0) {
                events.add(events.get(i - 1 - rng.nextInt(Math.min(300, i))));
                continue;
            }
            long delay = rng.nextInt(11) == 0 ? 260_000 : rng.nextInt(70_000);
            events.add(new Event("evt-" + i, "shop-" + rng.nextInt(12), rng.nextInt(4) == 0 ? REFUND : PAYMENT,
                    Math.max(0, i * 650L - delay), 1 + rng.nextInt(32_000)));
        }
        return events;
    }

    private static Map<String, Long> reconcile(List<Event> events) throws Exception {
        try (var connection = DriverManager.getConnection("jdbc:duckdb:");
             var statement = connection.createStatement();
             var script = ReplayTest.class.getResourceAsStream("/reconcile.sql")) {
            statement.executeUpdate("""
                    CREATE TABLE events (arrival INT, event_id VARCHAR, shop VARCHAR,
                    kind VARCHAR, occurred_at BIGINT, cents BIGINT)
                    """);
            connection.setAutoCommit(false);
            try (var insert = connection.prepareStatement("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?)")) {
                for (int i = 0; i < events.size(); i++) {
                    var event = events.get(i);
                    insert.setInt(1, i);
                    insert.setString(2, event.id());
                    insert.setString(3, event.shop());
                    insert.setString(4, event.kind().name());
                    insert.setLong(5, event.occurredAt());
                    insert.setLong(6, event.cents());
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            connection.commit();
            Map<String, Long> expected = new HashMap<>();
            try (var result = statement.executeQuery(new String(script.readAllBytes(), StandardCharsets.UTF_8))) {
                while (result.next()) {
                    expected.put(result.getString(1), result.getLong(2));
                }
            }
            return expected;
        }
    }

    private static void produce(Map<String, Object> common, String source, List<Event> events) throws Exception {
        try (var producer = new KafkaProducer<>(common, new StringSerializer(), new StringSerializer())) {
            var sends = new ArrayList<java.util.concurrent.Future<?>>();
            for (var event : events) {
                sends.add(producer.send(new ProducerRecord<>(source, event.id(), event.json())));
            }
            for (var sent : sends) {
                sent.get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static Map<String, Long> readTotals(Map<String, Object> common, String topic) {
        var config = new HashMap<>(common);
        config.put("isolation.level", "read_committed");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new LongDeserializer())) {
            var partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            var end = consumer.endOffsets(List.of(partition)).get(partition);
            Map<String, Long> result = new HashMap<>();
            long until = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (consumer.position(partition) < end && System.nanoTime() < until) {
                consumer.poll(Duration.ofMillis(200)).forEach(row -> result.put(row.key(), row.value()));
            }
            assertTrue(consumer.position(partition) >= end, "timed out reading committed totals");
            return result;
        }
    }

    private static Process start(String bootstrap, String id, Path state, String source, String target, Path logs) throws IOException {
        var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        return new ProcessBuilder(java, "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", classpath,
                Pipeline.class.getName(), bootstrap, id, state.toString(), source, target)
                .redirectErrorStream(true).redirectOutput(logs.toFile()).start();
    }

    private static void stop(Process process) throws InterruptedException {
        if (process.isAlive()) {
            process.destroy();
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor();
            }
        }
    }

    private static long offset(Admin admin, String app, String source) throws Exception {
        var offsets = admin.listConsumerGroupOffsets(app).partitionsToOffsetAndMetadata().get(4, TimeUnit.SECONDS);
        var entry = offsets.get(new TopicPartition(source, 0));
        return entry == null ? 0 : entry.offset();
    }

    private static void awaitOffset(Admin admin, Process process, String app, String source, int target) throws Exception {
        for (long until = System.nanoTime() + Duration.ofSeconds(40).toNanos(); System.nanoTime() < until; ) {
            assertTrue(process.isAlive(), app + " process stopped, see out/*.log");
            if (offset(admin, app, source) >= target) {
                return;
            }
            Thread.sleep(30);
        }
        throw new AssertionError(app + " did not commit through offset " + target);
    }

    private static void measure(Map<String, Object> metrics, String phase, long start, long processed) {
        double wall = (System.nanoTime() - start) / 1e9;
        metrics.put(phase, Map.of("seconds", wall, "events", processed, "events_per_second", processed / wall));
    }
}
