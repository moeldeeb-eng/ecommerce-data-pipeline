"""Publish and consume immutable incremental batches through Kafka."""
import argparse
import hashlib
import io
import json
import os
import re
import sys
import tempfile
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration import incremental_pipeline as pipeline

TOPIC = "ecommerce.incremental.v1"
GROUP = "ecommerce-warehouse-v1"
MAX_MESSAGE = 900_000
MAX_UNPACKED = 32 * 1024 * 1024
DATA_FILES = {
    "catalog_snapshot.csv", "product_price_anchors.csv", "customers.csv",
    "orders.csv", "order_items.csv", "payments.jsonl",
}
FILES = DATA_FILES | {"manifest.json"}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def pack(folder):
    if sum((folder / name).stat().st_size for name in FILES) > MAX_UNPACKED:
        raise ValueError("Raw batch too large; generate a smaller batch")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name in sorted(FILES):
            archive.writestr(name, (folder / name).read_bytes())
    payload = buffer.getvalue()
    if len(payload) > MAX_MESSAGE:
        raise ValueError("Kafka payload too large; generate a smaller batch")
    return payload


def unpack(payload, key):
    if len(payload) > MAX_MESSAGE:
        raise ValueError("Oversized Kafka payload")
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        members = archive.infolist()
        if (len(members) != len(FILES) or {i.filename for i in members} != FILES
                or sum(i.file_size for i in members) > MAX_UNPACKED):
            raise ValueError("Unexpected batch archive contents")
        files = {name: archive.read(name) for name in FILES}
    manifest = json.loads(files["manifest.json"])
    run_id, batch_id = manifest["parent_run_id"], manifest["batch_id"]
    for identity in (run_id, batch_id):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", identity):
            raise ValueError("Invalid batch identity")
    if (key != run_id.encode() or manifest["batch_type"] != "new_orders_only"
            or set(manifest["files"]) != DATA_FILES):
        raise ValueError("Kafka key or batch manifest mismatch")
    for name in DATA_FILES:
        metadata = manifest["files"][name]
        if (digest(files[name]) != metadata["sha256"]
                or len(files[name]) != metadata["bytes"]):
            raise ValueError(f"Kafka payload differs from manifest: {name}")
    return files, dict(run_id=run_id, batch_id=batch_id,
                       raw_manifest_sha256=digest(files["manifest.json"]))


def restore(files, folder):
    folder.parent.mkdir(parents=True, exist_ok=True)
    if not folder.exists():
        with tempfile.TemporaryDirectory(prefix=".kafka-", dir=folder.parent) as temp:
            staged = Path(temp) / "batch"
            staged.mkdir()
            for name, data in files.items():
                (staged / name).write_bytes(data)
            staged.rename(folder)
    for name, data in files.items():
        if pipeline.sha(folder / name) != digest(data):
            raise ValueError(f"Local batch differs from Kafka payload: {name}")


def process(payload, key):
    files, descriptor = unpack(payload, key)
    folder, _ = pipeline.paths(descriptor["run_id"], descriptor["batch_id"])
    restore(files, folder)
    pipeline.validate(descriptor)
    pipeline.transform(descriptor)
    pipeline.load(descriptor)
    return pipeline.quality_check(descriptor)


def publish(args):
    from confluent_kafka import Producer
    descriptor = pipeline.extract(args.run_id, args.batch_id)
    pipeline.validate(descriptor)
    folder, _ = pipeline.paths(args.run_id, args.batch_id)
    payload = pack(folder)
    key = args.run_id.encode()
    _, packed = unpack(payload, key)
    if packed != descriptor:
        raise ValueError("Prepared manifest changed during packaging")
    producer = Producer({"bootstrap.servers": args.broker,
                         "enable.idempotence": True, "acks": "all",
                         "message.timeout.ms": 30_000})
    deliveries = []
    producer.produce(args.topic, key=key, value=payload,
                     on_delivery=lambda error, message: deliveries.append((error, message)))
    if producer.flush(35) or len(deliveries) != 1 or deliveries[0][0] is not None:
        raise RuntimeError(f"Kafka delivery not confirmed: {deliveries}")
    message = deliveries[0][1]
    print(json.dumps(dict(**descriptor, bytes=len(payload),
                          partition=message.partition(), offset=message.offset())))


def consume_one(consumer, message):
    if message.error():
        raise RuntimeError(str(message.error()))
    report = process(message.value(), message.key())
    commits = consumer.commit(message=message, asynchronous=False)
    if not commits or any(partition.error is not None for partition in commits):
        raise RuntimeError(f"Kafka offset commit failed: {commits}")
    print(json.dumps(dict(batch_id=report["batch_id"], status="offset_committed",
                          partition=message.partition(), offset=message.offset())), flush=True)


def consume(args):
    from confluent_kafka import Consumer
    from dotenv import load_dotenv
    # Warehouse diagnostics normally receive these from the Airflow container.
    load_dotenv(pipeline.ROOT / ".env")
    os.environ.setdefault("POSTGRES_HOST", "127.0.0.1")
    os.environ.setdefault("POSTGRES_PORT", "5433")
    for name in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"):
        if not os.environ.get(name):
            raise ValueError(f"Missing configuration: {name}")
    consumer = Consumer({"bootstrap.servers": args.broker, "group.id": args.group,
                         "enable.auto.commit": False, "enable.auto.offset.store": False,
                         "auto.offset.reset": "earliest", "max.poll.interval.ms": 1_800_000})
    try:
        consumer.subscribe([args.topic])
        print(f"Listening: {args.topic} / {args.group}", flush=True)
        while True:
            message = consumer.poll(1)
            if message is not None:
                consume_one(consumer, message)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--topic", default=TOPIC)
    commands = parser.add_subparsers(dest="action", required=True)
    send = commands.add_parser("publish")
    send.add_argument("--run-id", required=True)
    send.add_argument("--batch-id", required=True)
    listen = commands.add_parser("consume")
    listen.add_argument("--group", default=GROUP)
    args = parser.parse_args()
    {"publish": publish, "consume": consume}[args.action](args)


if __name__ == "__main__":
    main()
