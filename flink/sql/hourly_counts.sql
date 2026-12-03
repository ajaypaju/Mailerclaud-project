-- Live submission counts per form, per hour.
--
--   Postgres WAL ──(postgres-cdc)──► Flink GROUP BY form_id, hour ──(jdbc upsert)──► form_hourly_counts
--
-- Submit with:  docker compose exec jobmanager ./bin/sql-client.sh -f /opt/flink/sql/hourly_counts.sql
-- Checkpointing (every 5s, exactly-once) and the restart strategy are set
-- cluster-wide in docker-compose.yml.

SET 'pipeline.name' = 'form-hourly-submission-counts';

-- Batch updates for 1s instead of emitting an upsert per incoming row. Under
-- load this collapses thousands of +1 updates per key into one write.
SET 'table.exec.mini-batch.enabled' = 'true';
SET 'table.exec.mini-batch.allow-latency' = '1s';
SET 'table.exec.mini-batch.size' = '5000';

-- SOURCE: the submissions table's change stream.
-- 'initial' = snapshot existing rows first, then follow the WAL. The WAL
-- position (LSN) reached is stored in every Flink checkpoint, and is only
-- acknowledged to Postgres' replication slot once a checkpoint completes, so
-- Postgres keeps any WAL Flink might still need to replay.
CREATE TABLE submissions_cdc (
    id          BIGINT,
    form_id     STRING,
    created_at  TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'app',
    'password' = 'secret',
    'database-name' = 'submissions',
    'schema-name' = 'public',
    'table-name' = 'submissions',
    'slot.name' = 'flink_submissions',
    'decoding.plugin.name' = 'pgoutput',
    'debezium.publication.name' = 'flink_submissions_pub',
    'debezium.publication.autocreate.mode' = 'filtered',
    'scan.incremental.snapshot.enabled' = 'true',
    'scan.startup.mode' = 'initial'
);

-- SINK: upsert by primary key. Each write carries the *absolute* count for
-- (form_id, hour_start), so re-writing after a replay is harmless (idempotent).
CREATE TABLE form_hourly_counts (
    form_id           STRING,
    hour_start        TIMESTAMP(3),
    submission_count  BIGINT,
    PRIMARY KEY (form_id, hour_start) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/submissions',
    'table-name' = 'form_hourly_counts',
    'username' = 'app',
    'password' = 'secret',
    'sink.buffer-flush.interval' = '1s',
    'sink.buffer-flush.max-rows' = '1000'
);

-- The hour bucket comes from the row's own created_at (event time), never
-- from the clock when Flink happens to see it. A replayed event therefore
-- always lands in the same bucket it did the first time.
--
-- This is a continuously-updating aggregate rather than a tumbling window:
-- a window only emits once the hour closes, while the task asks for counts
-- that update live as submissions arrive.
INSERT INTO form_hourly_counts
SELECT
    form_id,
    FLOOR(created_at TO HOUR) AS hour_start,
    COUNT(*)                  AS submission_count
FROM submissions_cdc
GROUP BY form_id, FLOOR(created_at TO HOUR);
