import json
import os
from pathlib import Path
import random
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, Producer
import psycopg


BROKERS = os.getenv("BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092")
POD = os.getenv("POD", "local")
STOP = threading.Event()


def log(kind, **fields):
    print(json.dumps({"time": datetime.now(timezone.utc).isoformat(), "pod": POD,
                      "kind": kind, **fields}), flush=True)


def connect():
    return psycopg.connect(host="postgres", dbname="events", user="events",
                          password=Path("/run/db/password").read_text().strip(), autocommit=True)


def producer_config():
    return {"bootstrap.servers": BROKERS, "client.id": POD, "acks": "all",
            "enable.idempotence": True, "message.timeout.ms": 60000,
            "allow.auto.create.topics": False}


def make_event(pod, index, users):
    rng = random.Random(f"{pod}:{index}")
    return {"event_id": str(uuid4()), "user_id": f"{pod}-u{index % users}",
            "seq": index // users + 1, "type": rng.choice(["page_view", "add_to_cart", "purchase"]),
            "produced_at": datetime.now(timezone.utc).isoformat(),
            "payload": {"poison": rng.random() < .02, "value": index}}


def produce():
    count = int(os.getenv("EVENTS_PER_PRODUCER", "300"))
    users = int(os.getenv("USERS_PER_PRODUCER", "6"))
    rate = float(os.getenv("RATE", "5"))
    key_mode = os.getenv("KEY_MODE", "user_id")
    if count < 1 or users < 1 or rate <= 0 or key_mode not in ("user_id", "none"):
        raise ValueError("invalid producer configuration")
    config = producer_config()
    config["partitioner"] = "murmur2_random"
    config["sticky.partitioning.linger.ms"] = 0
    producer = Producer(config)
    failures = []

    def delivered(error, message):
        if error:
            failures.append(str(error))
            log("delivery_error", error=str(error))

    with connect() as db:
        row = db.execute("SELECT sent FROM producer_progress WHERE pod=%s", (POD,)).fetchone()
        sent = row[0] if row else 0
        try:
            while sent < count and not STOP.is_set():
                event = make_event(POD, sent, users)
                while True:
                    try:
                        producer.produce("events", key=event["user_id"] if key_mode == "user_id" else None,
                                         value=json.dumps(event).encode(), on_delivery=delivered)
                        break
                    except BufferError:
                        producer.poll(.1)
                sent += 1
                producer.poll(0)
                if sent % 25 == 0:
                    log("generated", count=sent, buffered=len(producer))
                if failures:
                    raise RuntimeError("delivery failed")
                STOP.wait(1 / rate)
        finally:
            log("producer_flushing", generated=sent, buffered=len(producer))
            pending = producer.flush(65)
            log("producer_flushed", generated=sent, pending=pending, errors=len(failures))
            if pending or failures:
                raise RuntimeError("not all events were delivered")
            db.execute("INSERT INTO producer_progress VALUES (%s,%s) ON CONFLICT (pod) DO UPDATE SET sent=EXCLUDED.sent",
                       (POD, sent))


def send_dlt(producer, message, reason):
    result = []
    headers = {"error": reason, "original_topic": message.topic(),
               "original_partition": str(message.partition()), "original_offset": str(message.offset()),
               "attempts": "3"}
    producer.produce("events.dlt", key=message.key(), value=message.value(), headers=headers,
                     on_delivery=lambda error, _: result.append(error))
    while not result:
        producer.poll(.1)
    if result[0]:
        raise KafkaException(result[0])
    log("dlt", partition=message.partition(), offset=message.offset(), error=reason)


def consume():
    consumer = Consumer({"bootstrap.servers": BROKERS, "client.id": POD,
                         "group.id": "events-processor", "enable.auto.commit": False,
                         "enable.auto.offset.store": False, "auto.offset.reset": "earliest",
                         "partition.assignment.strategy": "range", "session.timeout.ms": 6000,
                         "allow.auto.create.topics": False})
    producer = Producer(producer_config())
    delay = int(os.getenv("PROCESSING_DELAY_MS", "50")) / 1000
    pending = 0

    def commit():
        nonlocal pending
        if not pending:
            return
        try:
            offsets = consumer.commit(asynchronous=False)
            log("committed", offsets=[{"partition": p.partition, "next_offset": p.offset} for p in offsets])
            pending = 0
        except KafkaException as error:
            log("commit_error", error=str(error))

    def assigned(client, partitions):
        try:
            positions = client.committed(partitions, timeout=10)
            log("assigned", offsets=[{"partition": p.partition, "next_offset": p.offset} for p in positions])
        except KafkaException as error:
            log("assignment_error", error=str(error))

    def revoked(client, partitions):
        commit()
        log("revoked", partitions=[p.partition for p in partitions])

    def lost(client, partitions):
        nonlocal pending
        pending = 0
        log("lost", partitions=[p.partition for p in partitions])

    consumer.subscribe(["events"], on_assign=assigned, on_revoke=revoked,
                       on_lost=lost)
    with connect() as db:
        try:
            while not STOP.is_set():
                message = consumer.poll(1)
                if message is None:
                    commit()
                    continue
                if message.error():
                    log("consume_error", error=str(message.error()))
                    continue
                event = json.loads(message.value())
                for attempt in range(1, 4):
                    try:
                        time.sleep(delay)
                        if event["payload"].get("poison"):
                            raise ValueError("poison event")
                        with db.transaction():
                            row = db.execute("INSERT INTO sink (event_id,user_id,seq,pod,topic,partition,offset_value) "
                                             "VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
                                             (event["event_id"], event["user_id"], event["seq"], POD,
                                              message.topic(), message.partition(), message.offset())).fetchone()
                            if row is None:
                                db.execute("UPDATE stats SET duplicates=duplicates+1 WHERE id=true")
                        log("stored", partition=message.partition(), offset=message.offset(),
                            seq=event["seq"], user_id=event["user_id"], duplicate=row is None)
                        break
                    except ValueError as error:
                        log("processing_error", attempt=attempt, error=str(error), event_id=event["event_id"])
                        if attempt == 3:
                            send_dlt(producer, message, str(error))
                consumer.store_offsets(message=message)
                pending += 1
                if pending >= 10 or event["payload"].get("poison"):
                    commit()
        finally:
            commit()
            consumer.close()
            producer.flush(65)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: STOP.set())
    signal.signal(signal.SIGINT, lambda *_: STOP.set())
    try:
        {"producer": produce, "consumer": consume}[sys.argv[1]]()
    except Exception as error:
        log("fatal", error=str(error))
        raise
