"""Kafka consumer debugger: prints what is really stored in the topic.

    python kafka/consumer.py                          # read everything from the beginning, stop when idle
    python kafka/consumer.py --group debug --commit   # behave like a normal consumer group
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from kafka import KafkaConsumer  # noqa: E402


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--topic", default="transactions")
    p.add_argument("--group", default=None, help="consumer group (default: none, nothing is committed)")
    p.add_argument("--commit", action="store_true", help="commit offsets (needs --group)")
    p.add_argument("--from-latest", action="store_true")
    p.add_argument("--max", type=int, default=0, help="stop after N messages")
    p.add_argument("--idle-timeout", type=float, default=5.0, help="stop after N s without messages")
    p.add_argument("--quiet", action="store_true", help="only print per-partition summary")
    args = p.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        group_id=args.group,
        enable_auto_commit=bool(args.commit and args.group),
        auto_offset_reset="latest" if args.from_latest else "earliest",
        consumer_timeout_ms=int(args.idle_timeout * 1000),
    )
    n, per_partition = 0, {}
    for msg in consumer:
        n += 1
        per_partition.setdefault(msg.partition, [msg.offset, msg.offset, 0])
        s = per_partition[msg.partition]
        s[1], s[2] = msg.offset, s[2] + 1
        if not args.quiet:
            print(f"p{msg.partition}@{msg.offset} key={msg.key.decode() if msg.key else None} "
                  f"value={msg.value.decode(errors='replace')}", flush=True)
        if args.max and n >= args.max:
            break
    consumer.close()
    for part in sorted(per_partition):
        first, last, cnt = per_partition[part]
        print(f"[consumer] partition {part}: {cnt} msgs (offsets {first}..{last})")
    print(f"[consumer] total {n} messages from '{args.topic}'")


if __name__ == "__main__":
    main()
