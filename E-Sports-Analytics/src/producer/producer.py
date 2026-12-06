"""
Python Producer - replays the historical E-Sports telemetry dataset into Kafka
as a continuous stream (real-time simulation).

Usage (from the project root):
    python src/producer/producer.py              # default 100 events/second
    python src/producer/producer.py --rate 200   # custom rate
"""

import argparse
import json
import math
import time
from pathlib import Path

import numpy as np
import pandas as pd
from kafka import KafkaProducer


def find_project_root() -> Path:
    """Walk up from this file until a folder containing data/raw is found."""
    for parent in Path(__file__).resolve().parents:
        if (parent / "data" / "raw").is_dir():
            return parent
    raise FileNotFoundError(
        "Could not find the project root (a folder containing data/raw)."
    )


# Project paths
PROJECT_ROOT = find_project_root()
DATA_PATH = PROJECT_ROOT / "data" / "raw" / "esports_events_raw.parquet"


# Kafka configuration
KAFKA_SERVER = "localhost:9092"
TOPIC = "esports-events"

# Default sending rate
EVENTS_PER_SECOND = 300


def normalize(value):
    """Convert pandas / numpy values into JSON-safe Python values."""

    if isinstance(value, np.ndarray):
        return normalize(value.tolist())

    if isinstance(value, dict):
        return {str(k): normalize(v) for k, v in value.items()}

    if isinstance(value, (list, tuple)):
        return [normalize(v) for v in value]

    if isinstance(value, np.generic):
        value = value.item()

    if value is None or value is pd.NA or value is pd.NaT:
        return None

    if isinstance(value, float) and not math.isfinite(value):
        return None

    if isinstance(value, pd.Timestamp):
        return value.isoformat()

    return value


def parse_args():
    parser = argparse.ArgumentParser(description="E-Sports telemetry producer")
    parser.add_argument(
        "--rate",
        type=int,
        default=EVENTS_PER_SECOND,
        help="events per second (default: %(default)s)"
    )
    return parser.parse_args()


def main():

    args = parse_args()
    rate = max(1, args.rate)

    print("Reading E-Sports dataset...")

    if not DATA_PATH.exists():
        raise FileNotFoundError(DATA_PATH)

    df = pd.read_parquet(DATA_PATH)

    print("Dataset shape:", df.shape)
    print("Connecting to Kafka...")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda v: json.dumps(
            v, ensure_ascii=False, allow_nan=False
        ).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all"
    )

    sent = 0
    pending = []

    interval = 1.0 / rate
    next_send_time = time.monotonic()

    try:

        for record in df.to_dict(orient="records"):

            # Maintain the target sending interval
            delay = next_send_time - time.monotonic()

            if delay > 0:
                time.sleep(delay)

            event = normalize(record)

            # Key = matchId: all events of one match go to the SAME partition,
            # so their order is preserved (needed for windows and streaks).
            key = str(event.get("matchId") or "unknown")

            pending.append(producer.send(TOPIC, key=key, value=event))
            sent += 1

            # Schedule the next event without catching up after delays
            next_send_time = time.monotonic() + interval

            # Confirm delivery once per second of data
            if len(pending) >= rate:

                for future in pending:
                    future.get(timeout=30)

                producer.flush()
                pending.clear()

                print(f"Successfully sent: {sent}")

        # Confirm remaining events
        for future in pending:
            future.get(timeout=30)

        producer.flush()

        print("\nAll events sent successfully!")
        print("Total events sent:", sent)
        print("Kafka topic:", TOPIC)

    finally:
        producer.close()


if __name__ == "__main__":
    main()
