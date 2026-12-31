-- how long each message waited, from the insert to being marked sent; one still unsent has waited until now
WITH waits AS (
    SELECT created_at, dispatched_at, 1000 * extract(epoch FROM coalesce(dispatched_at, now()) - created_at) AS ms
    FROM outbox_messages)
SELECT count(*) AS orders,
       count(*) FILTER (WHERE dispatched_at IS NULL) AS unsent,
       round(count(dispatched_at) / extract(epoch FROM max(dispatched_at) - min(created_at))) AS sent_per_s,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)) AS p50_ms,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)) AS p95_ms,
       round(max(ms)) AS max_ms
FROM waits;
