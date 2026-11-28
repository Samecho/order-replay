WITH ordered AS (
    SELECT *,
        max(occurred_at) OVER (ORDER BY arrival ROWS UNBOUNDED PRECEDING) AS high_water,
        row_number() OVER (PARTITION BY event_id ORDER BY arrival) AS duplicate_rank,
        occurred_at // 60000 * 60000 AS minute_ms
    FROM events
),
first_occurrence AS (
    SELECT shop, minute_ms,
        CASE WHEN high_water >= minute_ms + 180000 THEN 'correction' ELSE 'live' END AS channel,
        CASE WHEN kind = 'REFUND' THEN -cents ELSE cents END AS delta
    FROM ordered
    WHERE duplicate_rank = 1
)
SELECT channel || '|' || shop || '|' || minute_ms AS total_key, sum(delta)::BIGINT AS total
FROM first_occurrence
GROUP BY channel, shop, minute_ms
