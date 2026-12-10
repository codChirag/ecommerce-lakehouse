"""Generate deterministic JSONL order events for a Glue job smoke test."""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path


def generate(rows: int) -> list[dict[str, object]]:
    start = datetime(2025, 11, 1, 9, tzinfo=timezone.utc)
    cities = ["mumbai", "pune", "bengaluru", "hyderabad"]
    events = []
    for index in range(rows):
        event_time = start + timedelta(minutes=index * 7)
        events.append(
            {
                "event_id": f"evt-{index:05d}",
                "order_id": f"ord-{index // 2:05d}",
                "customer_id": f"cust-{index % 25:04d}",
                "event_type": "PAID" if index % 3 else " shipped ",
                "amount": round(250 + (index % 17) * 31.5, 2),
                "event_ts": event_time.isoformat().replace("+00:00", "Z"),
                "city": cities[index % len(cities)],
            }
        )
    return events


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=100)
    parser.add_argument("--output", default="sample/events.jsonl")
    args = parser.parse_args()
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8") as handle:
        for event in generate(args.rows):
            handle.write(json.dumps(event) + "\n")
    print(f"Wrote {args.rows} events to {output}")


if __name__ == "__main__":
    main()
