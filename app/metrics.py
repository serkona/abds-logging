from prometheus_client import Counter, Gauge, Histogram, Summary

requests = Counter("http_requests", "HTTP requests", ["method", "path", "status"])
latency = Histogram("http_duration_seconds", "HTTP response time", ["method", "path"])
parsed = Summary("parse_seconds", "Log parsing time")
minimum = Gauge("parse_min_seconds", "Shortest parsing time")
maximum = Gauge("parse_max_seconds", "Longest parsing time")
discarded = Counter("discarded_logs", "Invalid messages")
buffered = Gauge("buffered_logs", "Messages waiting for Kafka acknowledgement")
inserted = Counter("inserted_logs", "Logs written to ClickHouse")
inserts = Counter("clickhouse_inserts", "Insert batches", ["status"])
broker = Gauge("kafka_up", "Kafka broker availability", ["broker"])
