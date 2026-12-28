INSERT INTO logging.mart_logs_by_time_dist
SELECT toStartOfHour(created_at) AS hour, level, count()
FROM logging.logs_dist
WHERE NOT EXISTS (SELECT 1 FROM logging.mart_logs_by_time_dist)
GROUP BY hour, level;

INSERT INTO logging.mart_source_stats_dist
SELECT toStartOfHour(created_at) AS hour, source, count(),
       countIf(level IN ('error', 'fatal')), max(created_at)
FROM logging.logs_dist
WHERE NOT EXISTS (SELECT 1 FROM logging.mart_source_stats_dist)
GROUP BY hour, source;

INSERT INTO logging.mart_error_types_dist
SELECT toStartOfHour(created_at) AS hour, error_type, source, count()
FROM logging.logs_dist
WHERE level IN ('error', 'fatal') AND NOT EXISTS (SELECT 1 FROM logging.mart_error_types_dist)
GROUP BY hour, error_type, source;
