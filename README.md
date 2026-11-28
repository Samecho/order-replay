# order-replay

Kafka Streams keeps a running total of sales per shop and event-time minute. A partial refund subtracts its own amount. Repeated event IDs have no effect after their first occurrence. Events arriving after a window closes update a separate correction total.

On a real Kafka broker in Testcontainers, the app was killed with **9,000 events still uncommitted**. It caught up in **6.75 s**. Replaying all **12,000** events into empty state took **4.60 s**. The initial run matched DuckDB for the prefix, and the restarted and replayed runs both matched all **2,254** final totals, including **701** correction totals.

![Committed backlog time and throughput before a crash, after restart and from an empty state](results/replay.png)

~~~sh
docker compose run --rm test
~~~

Docker Compose runs Maven and gives Testcontainers access to the local Docker daemon. The integration test starts Kafka, launches the stream app in a separate JVM, kills it, and restarts the same application ID and state path. An independent DuckDB query derives the expected output directly from the original ordered input. The JSON report appears in `out/`. [Raw measurements](results/run.json).

Times start just before launching the app and end when Kafka reports the requested source offset committed. This includes JVM startup, group coordination and any state recovery. The event rate divides the backlog size by that time. It describes one local run.

## Late records and replay

There is one source partition. Every input record advances a persisted high-water mark to the largest event timestamp seen so far. If it reaches the end of a minute plus two minutes, subsequent first occurrences for that minute go to the correction total. Sum the live and correction totals to reconcile the minute. Each partial refund carries its own event ID. Keeping IDs in RocksDB allows deduplication across restarts. The ID store grows with the source.

The output topic holds cumulative totals keyed by channel, shop and minute. Kafka Streams uses `exactly_once_v2` to commit its offsets, changelogs and output records together. The event ID store handles a different problem, since two source records can carry the same business event.

Built with Java 21, Kafka Streams and RocksDB. [Kafka Streams processing and delivery](https://kafka.apache.org/43/streams/core-concepts/).
