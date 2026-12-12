"""Container 2, step 1: read the trades topic and confirm the records arrive.

Consumer group with subscribe(): Kafka splits the topic's partitions across the
group and keeps its committed offsets. A new group starts at the earliest record
the topic still holds. No commits yet (they start with the S3 write), so every
restart re-reads from the oldest record.
"""
import signal
import sys
import time

from confluent_kafka import Consumer

from config import AppConfig
from logger import setup_logger

logger = setup_logger("consumer")

# Committed offsets are stored under this name: don't rename it once commits start.
GROUP_ID = "lake-writer"
POLL_TIMEOUT = 1.0       # seconds; also how fast the loop notices a stop signal
SUMMARY_INTERVAL = 10    # seconds between INFO progress lines


def consumer_config(bootstrap):
    return {
        "bootstrap.servers": bootstrap,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        # confluent-kafka's default is True (commits every 5s in the background).
        "enable.auto.commit": False,
    }


def log_assignment(consumer, partitions):
    logger.info(f"assigned partitions: {sorted(p.partition for p in partitions)}")


def run(consumer, topic, stop, clock=time.time):
    consumer.subscribe([topic], on_assign=log_assignment)
    logger.info(f"subscribed to '{topic}' as group '{GROUP_ID}'")

    count = 0
    last_offsets = {}   # partition -> last offset read
    last_record = None
    next_summary = clock() + SUMMARY_INTERVAL

    while not stop():
        msg = consumer.poll(POLL_TIMEOUT)
        if msg is not None:
            if msg.error():
                logger.warning(f"poll error: {msg.error()}")
            else:
                key = msg.key().decode()
                value = msg.value().decode()
                count += 1
                last_offsets[msg.partition()] = msg.offset()
                last_record = f"{key} {value}"
                logger.debug(f"p{msg.partition()} @{msg.offset()} {key} {value}")

        if clock() >= next_summary:
            if count:
                offsets = ", ".join(f"p{p}@{o}" for p, o in sorted(last_offsets.items()))
                logger.info(f"read {count} records; last offsets {offsets}; latest: {last_record}")
                count = 0
            next_summary = clock() + SUMMARY_INTERVAL


def main():
    AppConfig.validate()

    stopping = []
    for signame in ("SIGINT", "SIGTERM"):
        signal.signal(getattr(signal, signame), lambda signum, frame: stopping.append(signum))

    consumer = Consumer(consumer_config(AppConfig.kafka_bootstrap_servers))
    try:
        run(consumer, AppConfig.kafka_topic, stop=lambda: bool(stopping))
    finally:
        # Leaves the group at once, so the partitions are free for the next start.
        consumer.close()
    logger.info("consumer stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
