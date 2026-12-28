import json
import os
import time
from queue import Empty, SimpleQueue
from threading import Event, Thread
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, Producer
from requests import RequestException

from app import metrics, storage
from app.parsers import parse

BROKERS = os.environ["KAFKA_BROKERS"]
TOPIC = "logs.raw"
GROUP = "logs_ingest"


def envelope(raw, fmt="json", source="", host="", environment=""):
    return json.dumps({"format": fmt, "raw": raw, "source": source, "host": host,
                       "environment": environment}, ensure_ascii=False).encode()


class Pipeline:
    def __init__(self):
        self.queue = SimpleQueue()
        self.stopped = Event()
        self.threads = [Thread(target=worker, daemon=True) for worker in (self.produce, self.consume)]

    def submit(self, messages):
        metrics.buffered.inc(len(messages))
        for message in messages:
            self.queue.put(message)

    def delivered(self, error, message):
        if error:
            self.queue.put(message.value())
        else:
            metrics.buffered.dec()

    def produce(self):
        producer = Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True,
                             "message.timeout.ms": 0, "linger.ms": 10})
        while not self.stopped.is_set():
            producer.poll(0)
            try:
                payload = self.queue.get(timeout=0.1)
            except Empty:
                continue
            try:
                producer.produce(TOPIC, payload, on_delivery=self.delivered)
            except BufferError:
                self.queue.put(payload)
                producer.poll(0.5)
        producer.flush(3)

    def consume(self):
        consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": GROUP,
                             "auto.offset.reset": "earliest", "enable.auto.commit": False,
                             "topic.metadata.refresh.interval.ms": 5000,
                             "session.timeout.ms": 10000, "fetch.wait.max.ms": 100})
        consumer.subscribe([TOPIC])
        fastest, slowest = float("inf"), 0
        try:
            while not self.stopped.is_set():
                messages = consumer.consume(5000, timeout=0.5)
                rows = []
                consumed = 0
                for message in messages:
                    if message.error():
                        continue
                    consumed += 1
                    start = time.perf_counter()
                    try:
                        rows.append(parse(message.value()))
                    except (KeyError, TypeError, ValueError, OverflowError):
                        metrics.discarded.inc()
                    elapsed = time.perf_counter() - start
                    metrics.parsed.observe(elapsed)
                    fastest, slowest = min(fastest, elapsed), max(slowest, elapsed)
                if not consumed:
                    continue
                metrics.minimum.set(fastest)
                metrics.maximum.set(slowest)
                batch_id = uuid4().hex
                while rows and not self.stopped.is_set():
                    try:
                        storage.insert(rows, batch_id)
                        metrics.inserted.inc(len(rows))
                        metrics.inserts.labels("success").inc()
                        break
                    except RequestException as exc:
                        metrics.inserts.labels("failure").inc()
                        print("ClickHouse:", exc)
                        self.stopped.wait(1)
                if not self.stopped.is_set():
                    try:
                        consumer.commit(asynchronous=False)
                        print(f"{TOPIC}: записано {len(rows)}, отброшено {consumed - len(rows)}")
                    except KafkaException as exc:
                        print("Kafka:", exc)
        finally:
            consumer.close()
