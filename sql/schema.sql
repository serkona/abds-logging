CREATE DATABASE IF NOT EXISTS logging ON CLUSTER logging;

CREATE TABLE IF NOT EXISTS logging.logs ON CLUSTER logging
(
    id UInt64 DEFAULT generateSnowflakeID(),
    created_at DateTime,
    received_at DateTime DEFAULT now(),
    level Enum8('debug'=1, 'info'=2, 'warn'=3, 'error'=4, 'fatal'=5),
    source String,
    host String,
    environment String,
    message String,
    format Enum8('json'=1, 'syslog'=2, 'clf'=3),
    user_id UInt64,
    duration_ms UInt32,
    http_status_code UInt16,
    error_type String,
    stack_trace String
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/logs', '{replica}')
PARTITION BY toYYYYMM(created_at)
ORDER BY (source, created_at, id);

CREATE TABLE IF NOT EXISTS logging.logs_dist ON CLUSTER logging AS logging.logs
ENGINE = Distributed(logging, logging, logs, cityHash64(source));

CREATE MATERIALIZED VIEW IF NOT EXISTS logging.mart_logs_by_time ON CLUSTER logging
(
    hour DateTime,
    level Enum8('debug'=1, 'info'=2, 'warn'=3, 'error'=4, 'fatal'=5),
    log_count UInt64
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/mart_logs_by_time', '{replica}')
PARTITION BY toYYYYMM(hour)
ORDER BY (hour, level) AS
SELECT toStartOfHour(created_at) AS hour, level, count() AS log_count
FROM logging.logs GROUP BY hour, level;

CREATE MATERIALIZED VIEW IF NOT EXISTS logging.mart_source_stats ON CLUSTER logging
(
    hour DateTime,
    source String,
    log_count UInt64,
    error_count UInt64,
    last_seen DateTime
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/mart_source_stats', '{replica}')
PARTITION BY toYYYYMM(hour)
ORDER BY (source, hour) AS
SELECT toStartOfHour(created_at) AS hour, source, count() AS log_count,
       countIf(level IN ('error', 'fatal')) AS error_count, max(created_at) AS last_seen
FROM logging.logs GROUP BY hour, source;

CREATE MATERIALIZED VIEW IF NOT EXISTS logging.mart_error_types ON CLUSTER logging
(
    hour DateTime,
    error_type String,
    source String,
    error_count UInt64
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/mart_error_types', '{replica}')
PARTITION BY toYYYYMM(hour)
ORDER BY (hour, error_type, source) AS
SELECT toStartOfHour(created_at) AS hour, error_type, source, count() AS error_count
FROM logging.logs WHERE level IN ('error', 'fatal')
GROUP BY hour, error_type, source;

CREATE TABLE IF NOT EXISTS logging.mart_logs_by_time_dist ON CLUSTER logging AS logging.mart_logs_by_time
ENGINE = Distributed(logging, logging, mart_logs_by_time, rand());

CREATE TABLE IF NOT EXISTS logging.mart_source_stats_dist ON CLUSTER logging AS logging.mart_source_stats
ENGINE = Distributed(logging, logging, mart_source_stats, cityHash64(source));

CREATE TABLE IF NOT EXISTS logging.mart_error_types_dist ON CLUSTER logging AS logging.mart_error_types
ENGINE = Distributed(logging, logging, mart_error_types, cityHash64(source));
