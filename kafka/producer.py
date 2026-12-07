"""Kafka producer: replays data/transactions.csv into a Kafka topic as JSON events.

    python kafka/producer.py                       # all 200 rows, as fast as possible
    python kafka/producer.py --delay 0.1           # 10 events/s -> watch Spark micro-batches
    python kafka/producer.py --limit 20 --delay 1  # slow trickle

Key = user_id (so all events of one user land in the same partition).
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from kafka import KafkaProducer  # noqa: E402  (kafka-python)
from utils.schema import event_to_json, read_events  # noqa: E402

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--topic", default="transactions")
    p.add_argument("--file", default=os.path.join(ROOT, "data", "transactions.csv"))
    p.add_argument("--delay", type=float, default=0.0, help="seconds to sleep between events")
    p.add_argument("--limit", type=int, default=0, help="send at most N events (0 = all)")
    p.add_argument("--quiet", action="store_true", help="only print a summary")
    args = p.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: str(k).encode(),
        value_serializer=lambda v: v.encode(),
        acks="all",
        linger_ms=5,
    )
    start = time.time()
    sent = 0
    for event in read_events(args.file):
        if args.limit and sent >= args.limit:
            break
        meta = producer.send(args.topic, key=event["user_id"], value=event_to_json(event)).get(timeout=10)
        sent += 1
        if not args.quiet:
            print(f"{time.strftime('%H:%M:%S')} sent p{meta.partition}@{meta.offset} "
                  f"key={event['user_id']} {event_to_json(event)}", flush=True)
        if args.delay:
            time.sleep(args.delay)
    producer.flush()
    producer.close()
    print(f"[producer] sent {sent} events to '{args.topic}' in {time.time() - start:.1f}s", flush=True)


if __name__ == "__main__":
    main()
