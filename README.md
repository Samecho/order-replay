# order-replay

Kafka Streams keeps a running total of sales per shop and event-time minute. A partial refund subtracts its own amount. Repeated event IDs have no effect after their first occurrence. Events arriving after a window closes update a separate correction total.

On a real Kafka broker in Testcontainers, uninterrupted processing, forced restart and replay from empty state all matched DuckDB's **2,254** final totals, including **701** correction totals. The killed app had **8,943 events** still uncommitted and caught up in **7.11 s**. Replaying all **12,000** events into empty state took **3.95 s**.

![Input offset commit times before and after a crash, from empty state, and in a warm app](results/replay.png)

~~~sh
docker compose run --rm test
~~~

Docker Compose runs Maven and gives Testcontainers access to the local Docker daemon. The test starts Kafka, launches the stream app in a separate JVM, kills it, and restarts it with the same application ID and state path. An independent DuckDB query derives the expected output directly from the ordered input. The JSON report appears in `out/`. [Raw measurements](results/run.json).

For the initial run, the restart and the replay, timing starts just before launching the app and ends when Kafka reports the requested source offset committed. This includes JVM startup, group coordination and any state recovery. The warm app's timing starts before sending its second batch. Each rate divides that phase's event count by its elapsed time. These results come from one local run.

## Late records and replay

There is one source partition. Every input record advances a persisted high-water mark to the largest event timestamp seen so far. If it reaches the end of a minute plus two minutes, subsequent first occurrences for that minute go to the correction total. Sum the live and correction totals to reconcile the minute. Each partial refund carries its own event ID. Keeping IDs in RocksDB allows deduplication across restarts. The ID store grows with the source.

The output topic holds cumulative totals keyed by channel, shop and minute. Kafka Streams uses `exactly_once_v2` to commit its offsets, changelogs and output records together. Two source records can still carry the same business event, which is why the pipeline keeps the ID store.

Built with Java 21, Kafka Streams and RocksDB. [Kafka Streams processing and delivery](https://kafka.apache.org/43/streams/core-concepts/).
