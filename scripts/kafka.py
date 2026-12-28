import sys
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from app.pipeline import BROKERS, GROUP, TOPIC


def create(admin):
    topic = NewTopic(TOPIC, num_partitions=6, replication_factor=3,
                     config={"min.insync.replicas": "2"})
    try:
        admin.create_topics([topic], request_timeout=60)[TOPIC].result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def wait():
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": GROUP, "enable.auto.commit": False})
    try:
        parts = consumer.list_topics(TOPIC, timeout=15).topics[TOPIC].partitions
        if not parts:
            raise RuntimeError("Нет партиций " + TOPIC)
        partitions = [TopicPartition(TOPIC, i) for i in parts]
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            offsets = consumer.committed(partitions, timeout=15)
            lag = sum(consumer.get_watermark_offsets(p, timeout=15)[1] - max(0, p.offset) for p in offsets)
            print(f"{GROUP}: lag = {lag}")
            if lag == 0:
                return
            time.sleep(2)
        raise TimeoutError(GROUP)
    finally:
        consumer.close()


def drop(admin):
    groups = admin.list_consumer_groups().result().valid
    if any(group.group_id == GROUP for group in groups):
        admin.delete_consumer_groups([GROUP])[GROUP].result()
    if TOPIC in admin.list_topics(timeout=15).topics:
        admin.delete_topics([TOPIC], operation_timeout=30)[TOPIC].result()


if __name__ == "__main__":
    if sys.argv[1] == "wait":
        wait()
    else:
        admin = AdminClient({"bootstrap.servers": BROKERS})
        {"create": create, "drop": drop}[sys.argv[1]](admin)
