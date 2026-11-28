package dev.samecho.orders;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static dev.samecho.orders.Event.Kind.PAYMENT;
import static dev.samecho.orders.Event.Kind.REFUND;
import static org.junit.jupiter.api.Assertions.assertEquals;

class PipelineTest {
    @TempDir Path state;

    @Test
    void routesAtTheExactGraceBoundaryAndAppliesPartialRefundsOnce() throws Exception {
        try (var driver = new TopologyTestDriver(Pipeline.topology("in", "out"),
                Pipeline.settings("localhost:9092", "test", state))) {
            var input = driver.createInputTopic("in", new StringSerializer(), new StringSerializer());
            var output = driver.createOutputTopic("out", new StringDeserializer(), new LongDeserializer());
            Event payment = new Event("sale", "coffee", PAYMENT, 59_000, 1100);
            Event partial = new Event("partial", "coffee", REFUND, 55_000, 300);
            for (Event event : new Event[]{
                    payment, new Event("newer", "books", PAYMENT, 179_999, 500),
                    partial, partial, new Event("tick", "books", PAYMENT, 180_000, 100),
                    new Event("late", "coffee", REFUND, 58_000, 200), payment}) {
                input.pipeInput(event.id(), event.json());
            }
            var latest = new HashMap<String, Long>();
            output.readKeyValuesToList().forEach(row -> latest.put(row.key, row.value));
            assertEquals(Map.of(
                    "live|coffee|0", 800L, "correction|coffee|0", -200L,
                    "live|books|120000", 500L, "live|books|180000", 100L), latest);
        }
    }
}
