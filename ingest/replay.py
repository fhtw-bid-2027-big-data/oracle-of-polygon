"""Replay frozen JSONL trades to Kafka and verify the broker's stored records."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import gzip
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
from time import monotonic

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import ConfigResource, KafkaAdminClient
from kafka.errors import KafkaError, TopicAlreadyExistsError


TRADE_PART = re.compile(r"trades(?:-[0-9]+)?\.jsonl(?:\.gz)?")
TIMESTAMP_CONFIG = "message.timestamp.type"
LOG_APPEND_TIME = "LogAppendTime"
LOG_APPEND_TIMESTAMP_TYPE = 1
TIMEOUT_SECONDS = 30
BATCH_SIZE = 500
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MILLISECOND = timedelta(milliseconds=1)


def load_trades(snapshot):
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    run_id = manifest["run_id"]
    if not isinstance(run_id, str) or not run_id.strip() or "|" in run_id:
        raise ValueError("The manifest must contain a nonempty run_id without a pipe")
    parts = sorted(name for name in manifest["files"] if TRADE_PART.fullmatch(name))
    if not parts:
        raise ValueError("The manifest does not list any trade JSONL files")

    rows = []
    for name in parts:
        path = snapshot / name
        entry = manifest["files"][name]
        with path.open("rb") as source:
            if file_digest(source, "sha256").hexdigest() != entry["sha256"]:
                raise ValueError(f"SHA-256 mismatch for {path}")
        open_part = gzip.open if path.suffix == ".gz" else open
        row_count = 0
        with open_part(path, "rb") as source:
            for row_count, line in enumerate(source, 1):
                payload = line[:-2] if line.endswith(b"\r\n") else line.removesuffix(b"\n")
                try:
                    row = json.loads(payload.decode("utf-8"))
                    record_id = row["record_id"]
                    trade_utc = row["trade_utc"]
                    if not isinstance(record_id, str) or not record_id.strip():
                        raise ValueError("record_id must be a nonempty string")
                    if not isinstance(trade_utc, str) or not trade_utc.endswith("Z"):
                        raise ValueError("trade_utc must be an ISO 8601 UTC timestamp ending in Z")
                    timestamp = datetime.fromisoformat(trade_utc)
                    if timestamp.tzinfo is None:
                        raise ValueError("trade_utc must contain a UTC time")
                except (KeyError, TypeError, ValueError) as error:
                    raise ValueError(f"Cannot replay {path}:{row_count}: {error}") from error
                key = f"{run_id}|{record_id}".encode("utf-8")
                rows.append((key, payload, (timestamp - EPOCH) // MILLISECOND))
        if row_count != entry["rows"]:
            raise ValueError(f"{path} has {row_count} rows, expected {entry['rows']}")
    return run_id, rows


def topic_timestamp_type(admin, topic):
    configs = admin.describe_configs(
        [ConfigResource("topic", topic, [TIMESTAMP_CONFIG])], config_filter="all"
    )
    return configs.get("topic", {}).get(topic, {}).get(TIMESTAMP_CONFIG, {}).get("value")


def ensure_topic(bootstrap, topic, *, create):
    with KafkaAdminClient(bootstrap_servers=bootstrap) as admin:
        if create:
            try:
                admin.create_topics({topic: {
                    "num_partitions": 1,
                    "replication_factor": 1,
                    "configs": {TIMESTAMP_CONFIG: LOG_APPEND_TIME},
                }})
            except TopicAlreadyExistsError:
                pass
        admin.wait_for_topics([topic])
        actual = topic_timestamp_type(admin, topic)
        if create and actual != LOG_APPEND_TIME:
            changes = ConfigResource("topic", topic, {TIMESTAMP_CONFIG: LOG_APPEND_TIME})
            result = admin.alter_configs([changes], incremental=True)
            if result["topic"][topic] != "OK":
                raise RuntimeError(f"Cannot set {TIMESTAMP_CONFIG} on {topic}: {result['topic'][topic]}")
            actual = topic_timestamp_type(admin, topic)
        if actual != LOG_APPEND_TIME:
            raise RuntimeError(f"{topic} uses {TIMESTAMP_CONFIG}={actual!r}; expected {LOG_APPEND_TIME}")


def publish(bootstrap, topic, header, rows):
    acknowledged = defaultdict(dict)
    producer = KafkaProducer(bootstrap_servers=bootstrap, acks="all", enable_idempotence=True)
    try:
        for start in range(0, len(rows), BATCH_SIZE):
            batch = rows[start:start + BATCH_SIZE]
            futures = [
                producer.send(topic, key=key, value=payload, headers=[header], timestamp_ms=timestamp_ms)
                for key, payload, timestamp_ms in batch
            ]
            for future, (key, payload, _) in zip(futures, batch, strict=True):
                metadata = future.get(timeout=TIMEOUT_SECONDS)
                partition = TopicPartition(topic, metadata.partition)
                acknowledged[partition][metadata.offset] = (key, payload)
    finally:
        producer.close(timeout=TIMEOUT_SECONDS)
    return acknowledged


def read_offsets(consumer, starts, ends):
    partitions = {partition for partition in starts if starts[partition] < ends[partition]}
    consumer.assign(list(partitions))
    for partition in partitions:
        consumer.seek(partition, starts[partition])

    deadline = monotonic() + TIMEOUT_SECONDS
    while partitions:
        previous = {partition: consumer.position(partition) for partition in partitions}
        for partition, messages in consumer.poll(timeout_ms=1000).items():
            for message in messages:
                if message.offset < ends[partition]:
                    yield partition, message
        current = {partition: consumer.position(partition) for partition in partitions}
        complete = {partition for partition in partitions if current[partition] >= ends[partition]}
        consumer.pause(*complete)
        partitions -= complete
        if current != previous:
            deadline = monotonic() + TIMEOUT_SECONDS
        elif monotonic() >= deadline:
            raise RuntimeError(f"Timed out reading Kafka partitions {sorted(partitions)}")


def verify_acknowledgements(consumer, header, acknowledged):
    starts = {partition: min(offsets) for partition, offsets in acknowledged.items()}
    ends = {partition: max(offsets) + 1 for partition, offsets in acknowledged.items()}
    count = 0
    for partition, message in read_offsets(consumer, starts, ends):
        expected = acknowledged[partition].pop(message.offset, None)
        if expected is None:
            continue
        if ((message.key, message.value) != expected or list(message.headers) != [header]
                or message.timestamp_type != LOG_APPEND_TIMESTAMP_TYPE):
            raise RuntimeError(f"Replay record mismatch at {partition}, offset {message.offset}")
        count += 1
    if any(acknowledged.values()):
        raise RuntimeError("Not all acknowledged Kafka offsets were readable")
    return count


def verify_retained(consumer, topic, header, rows, expected_replays):
    partition_ids = consumer.partitions_for_topic(topic)
    if not partition_ids:
        raise RuntimeError(f"No readable partitions for {topic}")
    partitions = [TopicPartition(topic, partition) for partition in partition_ids]
    starts = consumer.beginning_offsets(partitions)
    ends = consumer.end_offsets(partitions)
    expected = Counter((key, payload) for key, payload, _ in rows)
    for key in expected:
        expected[key] *= expected_replays
    count = 0
    for partition, message in read_offsets(consumer, starts, ends):
        run_headers = [item for item in message.headers if item[0] == "run_id"]
        if run_headers != [header]:
            continue
        key = (message.key, message.value)
        if expected[key] <= 0 or message.timestamp_type != LOG_APPEND_TIMESTAMP_TYPE:
            raise RuntimeError(f"Unexpected replay record at {partition}, offset {message.offset}")
        expected[key] -= 1
        count += 1
    missing = sum(expected.values())
    if missing:
        raise RuntimeError(f"Kafka is missing {missing} replay records for this run")
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path, help="directory containing manifest.json")
    parser.add_argument("--topic", default="trades", help="Kafka replay topic, default: trades")
    parser.add_argument("--verify-only", type=int, metavar="REPLAYS",
                        help="verify this many complete publishes remain readable, without publishing")
    args = parser.parse_args()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "").strip()
    if not bootstrap:
        parser.error("set KAFKA_BOOTSTRAP to your Kafka broker address")
    if args.verify_only is not None and args.verify_only < 1:
        parser.error("--verify-only requires a positive replay count")

    try:
        run_id, rows = load_trades(args.snapshot)
        header = ("run_id", run_id.encode("utf-8"))
        ensure_topic(bootstrap, args.topic, create=args.verify_only is None)
        publish_seconds = None
        if args.verify_only is None:
            started = monotonic()
            acknowledged = publish(bootstrap, args.topic, header, rows)
            publish_seconds = monotonic() - started
            acknowledged_count = sum(len(offsets) for offsets in acknowledged.values())
            if acknowledged_count != len(rows):
                raise RuntimeError(f"Expected {len(rows)} acknowledged offsets, got {acknowledged_count}")
        else:
            acknowledged_count = 0

        with KafkaConsumer(bootstrap_servers=bootstrap, group_id=None, enable_auto_commit=False,
                           auto_offset_reset="none", allow_auto_create_topics=False) as consumer:
            if args.verify_only is None:
                verified = verify_acknowledgements(consumer, header, acknowledged)
            else:
                verified = verify_retained(consumer, args.topic, header, rows, args.verify_only)
    except (OSError, EOFError, KeyError, TypeError, ValueError, RuntimeError, KafkaError) as error:
        parser.exit(1, f"Replay failed: {error}\n")

    print(json.dumps({"run_id": run_id, "topic": args.topic, "timestamp_type": LOG_APPEND_TIME,
                      "snapshot_rows": len(rows), "acknowledged": acknowledged_count,
                      "verified_readable": verified,
                      "publish_seconds": publish_seconds,
                      "acknowledgements_per_second": acknowledged_count / publish_seconds if publish_seconds else None}))


if __name__ == "__main__":
    main()
