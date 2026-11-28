# order-replay

Kafka Streams keeps a running total of sales per shop and event-time minute. A partial refund subtracts its own amount. A repeated event ID has no effect after its first occurrence.

After a minute has ended and the input's largest event timestamp reaches two minutes past its end, new events for that minute update a correction total. Add the live total and correction to reconcile the minute. A single input partition gives the two totals a reproducible arrival order.

~~~sh
docker compose run --rm test
~~~

The first test exercises the exact grace boundary, out-of-order refunds and duplicate event IDs. Kafka transactions commit offsets, changelog records and totals together. The event ID store is still needed because the source can contain the same payment twice.
