import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task
from confluent_kafka import Producer

LOGS = Path("/data/logs")
OFFSETS = Path("/data/offsets")


def pack(path, raw):
    if path.suffix == ".jsonl":
        fmt, source, env = "json", "", ""
    elif path.name == "services.log":
        fmt, source, env = "syslog", "", "production"
    else:
        fmt, source, env = "clf", path.stem, "production"
    return json.dumps({"source": source, "host": "", "environment": env, "format": fmt, "raw": raw}).encode()


@dag(schedule="@daily", start_date=datetime(2026, 1, 1, tzinfo=UTC), catchup=False,
     max_active_runs=1, default_args={"retries": 2, "retry_delay": timedelta(seconds=10)})
def file_ingest():
    @task
    def list_files():
        return sorted(p.name for p in LOGS.iterdir() if p.suffix in (".jsonl", ".log"))

    @task
    def send(name):
        path = LOGS / name
        mark = OFFSETS / (name + ".json")
        state = json.loads(mark.read_text()) if mark.exists() else {}
        sent = dropped = 0
        errors = []

        def delivered(error, message):
            if error:
                errors.append(str(error))

        producer = Producer({"bootstrap.servers": os.environ["KAFKA_BROKERS"],
                             "enable.idempotence": True, "linger.ms": 20})
        try:
            file = path.open("rb")
        except OSError as exc:
            print(name, exc)
            return 0, 1
        with file:
            stat = os.fstat(file.fileno())
            if state.get("inode") == stat.st_ino and state["offset"] <= stat.st_size:
                file.seek(state["offset"])
            for line in file:
                try:
                    raw = line.decode().rstrip("\r\n")
                except UnicodeDecodeError:
                    dropped += 1
                    continue
                if not raw.strip():
                    dropped += 1
                    continue
                producer.produce("logs.raw", pack(path, raw), on_delivery=delivered)
                sent += 1
                if sent % 1000 == 0:
                    producer.poll(0)
            if producer.flush(60) or errors:
                raise RuntimeError(f"Ошибка загрузки {name}: {errors[:1]}")
            tmp = mark.with_suffix(".tmp")
            tmp.write_text(json.dumps({"inode": stat.st_ino, "offset": file.tell()}))
            tmp.replace(mark)
        return sent, dropped

    @task
    def report(results):
        counts = list(results)
        print("Отправлено", sum(row[0] for row in counts), "отброшено", sum(row[1] for row in counts))

    report(send.expand(name=list_files()))


file_ingest()
