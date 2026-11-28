import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
import os
import time
from uuid import UUID, uuid4

from confluent_kafka import Consumer, TopicPartition

from app import BROKERS, connect


def expected_sequences(count, users):
    return {f"p{pod}-u{user}": set(range(1, (count + users - 1 - user) // users + 1))
            for pod in range(1, 4) for user in range(users)}


def analyze(sink, dead, expected):
    present = defaultdict(set)
    by_id, by_seq = {}, {}
    invalid = []
    for event_id, user, seq in sink + dead:
        try:
            UUID(event_id)
        except ValueError:
            invalid.append(f"invalid UUID: {event_id}")
        if event_id in by_id and by_id[event_id] != (user, seq):
            invalid.append(f"event_id reused: {event_id}")
        if (user, seq) in by_seq and by_seq[user, seq] != event_id:
            invalid.append(f"seq reused: {user}/{seq}")
        by_id[event_id] = (user, seq)
        by_seq[user, seq] = event_id
        present[user].add(seq)
    overlap = {row[0] for row in sink} & {row[0] for row in dead}
    if overlap:
        invalid.append(f"events in both sink and DLT: {len(overlap)}")
    missing = {user: sorted(seqs - present[user]) for user, seqs in expected.items()}
    unexpected = sum(len(seqs - expected.get(user, set())) for user, seqs in present.items())
    maximum = defaultdict(int)
    violations = 0
    for _, user, seq in sink:
        if seq < maximum[user]:
            violations += 1
        maximum[user] = max(maximum[user], seq)
    return {"missing": missing, "unexpected": unexpected, "invalid": invalid,
            "order_violations": violations, "accounted": len(by_seq)}


def read_dlt():
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": "verify-" + str(uuid4()),
                         "enable.auto.commit": False, "enable.partition.eof": False})
    rows, invalid = [], []
    try:
        ends = {p: consumer.get_watermark_offsets(TopicPartition("events.dlt", p), timeout=5)[1]
                for p in range(3)}
        consumer.assign([TopicPartition("events.dlt", p, 0) for p in range(3)])
        positions = {p: 0 for p in range(3)}
        deadline = time.monotonic() + 20
        while any(positions[p] < ends[p] for p in ends):
            if time.monotonic() > deadline:
                raise TimeoutError("reading DLT snapshot timed out")
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            positions[message.partition()] = message.offset() + 1
            if message.offset() >= ends[message.partition()]:
                continue
            event = json.loads(message.value())
            headers = {k: v.decode() for k, v in message.headers() or []}
            try:
                valid = (event["payload"].get("poison") is True and headers["error"]
                         and headers["original_topic"] == "events"
                         and 0 <= int(headers["original_partition"]) < 3
                         and int(headers["original_offset"]) >= 0 and headers["attempts"] == "3")
            except (KeyError, ValueError):
                valid = False
            if not valid:
                invalid.append(f"invalid DLT record: {event['event_id']}")
            rows.append((event["event_id"], event["user_id"], event["seq"]))
    finally:
        consumer.close()
    return rows, invalid


def main():
    print(os.environ["GITHUB_LOGIN"], datetime.now(timezone.utc).isoformat(), flush=True)
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait", type=float, default=0)
    args = parser.parse_args()
    expected = expected_sequences(int(os.getenv("EVENTS_PER_PRODUCER", "300")),
                                  int(os.getenv("USERS_PER_PRODUCER", "6")))
    deadline = time.monotonic() + args.wait
    with connect() as db:
        while True:
            sink = db.execute("SELECT event_id::text,user_id,seq FROM sink ORDER BY arrival_id").fetchall()
            duplicates = db.execute("SELECT duplicates FROM stats").fetchone()[0]
            dead, invalid = read_dlt()
            report = analyze(sink, dead, expected)
            report["invalid"].extend(invalid)
            if not any(report["missing"].values()) or time.monotonic() >= deadline:
                break
            print(f"waiting: accounted={report['accounted']}/{sum(map(len, expected.values()))}", flush=True)
            time.sleep(5)
    for user, missing in report["missing"].items():
        print(f"{user}: missing={missing}")
    print(f"sink={len(sink)} dlt={len({row[0] for row in dead})} expected={sum(map(len, expected.values()))}")
    missing_count = sum(map(len, report["missing"].values()))
    print(f"missing={missing_count} duplicates_discarded={duplicates} order_violations={report['order_violations']}")
    print(f"unexpected={report['unexpected']} invalid={report['invalid']}")
    ok = not (missing_count or report["unexpected"] or report["invalid"])
    if os.getenv("KEY_MODE", "user_id") == "user_id" and report["order_violations"]:
        ok = False
    print("PASS" if ok else "FAIL", flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
