import json
import random
import signal
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from confluent_kafka import Producer

from app.pipeline import BROKERS, TOPIC, envelope

ACTIVE = ("payment", "cart", "accounts", "orders", "search", "catalog", "delivery", "billing")
LEVELS = ("debug", "info", "warn", "error", "fatal")
ERRORS = ("TimeoutError", "ConnectionError", "ValueError", "PermissionError")
FILES = {"json": "app.jsonl", "syslog": "services.log", "clf": "gateway.log"}
HOST = "web-01"


def line(fmt, date, service, level, number):
    timestamp = date.strftime("%Y-%m-%dT%H:%M:%SZ")
    code = {"debug": 200, "info": 200, "warn": 404, "error": 503, "fatal": 500}[level]
    if fmt == "clf":
        return f'10.0.0.7 - - [{date:%d/%b/%Y:%H:%M:%S %z}] "GET /orders/{number} HTTP/1.1" {code} 1234'
    message = f"Order {number} " + ("failed" if code >= 500 else "processed")
    if fmt == "syslog":
        pri = {"debug": 135, "info": 134, "warn": 132, "error": 131, "fatal": 130}[level]
        return f"<{pri}>1 {timestamp} {HOST} {service} 42 ID1 - {message}"
    return json.dumps({
        "created_at": timestamp, "level": level, "source": service, "host": HOST,
        "message": message, "environment": "production", "user_id": number,
        "duration_ms": random.randint(1, 1500), "http_status_code": code,
        "error_type": random.choice(ERRORS) if code >= 500 else "",
    })


def generate():
    folder = Path("data/logs")
    folder.mkdir(parents=True, exist_ok=True)
    now = datetime.now(UTC)
    for fmt, name in FILES.items():
        path = folder / name
        tmp = path.with_suffix(".tmp")
        with tmp.open("w") as out:
            for i in range(50000):
                service = random.choice((*ACTIVE, "legacy"))
                level = random.choice(LEVELS)
                age = random.randint(10800 if service == "legacy" else 0, 30 * 86400)
                if i < len(ACTIVE):
                    service, age = ACTIVE[i], i
                elif fmt == "json" and i < 1200:
                    service, level, age = "payment", "error", random.randrange(3600)
                print(line(fmt, now - timedelta(seconds=age), service, level, i), file=out)
        tmp.replace(path)
        print(name, 50000)


def stream():
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    producer = Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True, "linger.ms": 20})
    sent = 0
    while running:
        now = datetime.now(UTC)
        for _ in range(200):
            fmt = ("json", "syslog", "clf")[sent % 3]
            service = "gateway" if fmt == "clf" else random.choice(ACTIVE)
            level = "error" if service == "payment" else random.choice(["info"] * 90 + list(LEVELS))
            raw = line(fmt, now, service, level, sent) if sent % 100 else "broken log"
            producer.produce(TOPIC, envelope(raw, fmt, service, HOST, "production"))
            sent += 1
        producer.poll(0)
        time.sleep(0.35)
    if producer.flush(8):
        raise RuntimeError("Kafka delivery timed out")
    print("Отправлено", sent)


if __name__ == "__main__":
    stream() if sys.argv[1:] == ["stream"] else generate()
