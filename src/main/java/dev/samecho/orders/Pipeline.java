package dev.samecho.orders;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;

public final class Pipeline {
    static final long WINDOW_MS = 60_000;
    static final long GRACE_MS = 120_000;
    private static final String SEEN = "event-ids";
    private static final String TOTAL = "shop-minute-totals";
    private static final String CLOCK = "input-time";

    private Pipeline() {}

    public static Topology topology(String source, String destination) {
        var builder = new StreamsBuilder();
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(SEEN), Serdes.String(), Serdes.Long()));
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(TOTAL), Serdes.String(), Serdes.Long()));
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(CLOCK), Serdes.String(), Serdes.Long()));
        builder.stream(source, Consumed.with(Serdes.String(), Serdes.String())
                        .withTimestampExtractor((record, partitionTime) -> Event.parse((String) record.value()).occurredAt()))
                .process(Sum::new, SEEN, TOTAL, CLOCK)
                .to(destination, Produced.with(Serdes.String(), Serdes.Long()));
        return builder.build();
    }

    static Properties settings(String bootstrap, String appId, Path stateDir) {
        var properties = new Properties();
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        properties.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toAbsolutePath().toString());
        properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        properties.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
        properties.put("consumer.auto.offset.reset", "earliest");
        properties.put("consumer.session.timeout.ms", 6000);
        properties.put("consumer.heartbeat.interval.ms", 1500);
        return properties;
    }

    private static final class Sum implements Processor<String, String, String, Long> {
        private ProcessorContext<String, Long> context;
        private KeyValueStore<String, Long> seen;
        private KeyValueStore<String, Long> totals;
        private KeyValueStore<String, Long> clock;

        @Override
        public void init(ProcessorContext<String, Long> context) {
            this.context = context;
            seen = context.getStateStore(SEEN);
            totals = context.getStateStore(TOTAL);
            clock = context.getStateStore(CLOCK);
        }

        @Override
        public void process(Record<String, String> record) {
            Event event = Event.parse(record.value());
            Long savedTime = clock.get("max");
            long eventTime = event.occurredAt();
            long highWater = savedTime == null ? eventTime : Math.max(savedTime, eventTime);
            if (savedTime == null || highWater > savedTime) {
                clock.put("max", highWater);
            }
            if (seen.get(event.id()) != null) {
                return;
            }
            seen.put(event.id(), eventTime);
            long minute = eventTime / WINDOW_MS * WINDOW_MS;
            String route = highWater >= minute + WINDOW_MS + GRACE_MS ? "correction" : "live";
            String key = route + "|" + event.shop() + "|" + minute;
            Long previous = totals.get(key);
            long total = Math.addExact(previous == null ? 0 : previous, event.signedCents());
            totals.put(key, total);
            context.forward(new Record<>(key, total, eventTime));
        }
    }

    public static void main(String[] args) throws InterruptedException {
        if (args.length != 5) {
            throw new IllegalArgumentException("usage: Pipeline BOOTSTRAP APP_ID STATE_DIR SOURCE DESTINATION");
        }
        var shutdown = new CountDownLatch(1);
        var streams = new KafkaStreams(topology(args[3], args[4]), settings(args[0], args[1], Path.of(args[2])));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(8));
            shutdown.countDown();
        }));
        streams.setUncaughtExceptionHandler(error -> {
            error.printStackTrace();
            shutdown.countDown();
            return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        streams.start();
        shutdown.await();
    }
}
