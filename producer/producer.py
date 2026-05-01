import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094"
).split(",")
TOPIC = os.getenv("KAFKA_TOPIC", "driver-locations")
NUM_DRIVERS = int(os.getenv("NUM_DRIVERS", "8"))
SLEEP_SECONDS = float(os.getenv("SLEEP_SECONDS", "2"))
CITY_CENTER_LAT = float(os.getenv("CITY_CENTER_LAT", "19.0760"))
CITY_CENTER_LON = float(os.getenv("CITY_CENTER_LON", "72.8777"))

running = True


def handle_shutdown(signum, frame):
    global running
    running = False
    print(f"Received signal {signum}. Shutting down producer...")


def random_driver_start():
    return {
        "lat": CITY_CENTER_LAT + random.uniform(-0.02, 0.02),
        "lon": CITY_CENTER_LON + random.uniform(-0.02, 0.02),
        "speed": random.uniform(18, 45),
    }


def jitter_location(state):
    state["lat"] += random.uniform(-0.0008, 0.0008)
    state["lon"] += random.uniform(-0.0008, 0.0008)
    state["speed"] = max(0, min(80, state["speed"] + random.uniform(-3, 3)))


def build_message(driver_id, state):
    return {
        "driver_id": driver_id,
        "latitude": round(state["lat"], 6),
        "longitude": round(state["lon"], 6),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "speed": round(state["speed"], 2),
    }


def main():
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5,
    )

    drivers = {f"driver-{i:03d}": random_driver_start() for i in range(1, NUM_DRIVERS + 1)}
    print(
        f"Producer started. Sending {NUM_DRIVERS} driver updates every {SLEEP_SECONDS} seconds to '{TOPIC}'."
    )

    while running:
        for driver_id, state in drivers.items():
            jitter_location(state)
            payload = build_message(driver_id, state)
            producer.send(TOPIC, key=driver_id, value=payload)
            print(
                f"[PRODUCER] key={driver_id} lat={payload['latitude']} lon={payload['longitude']} speed={payload['speed']}"
            )

        producer.flush()
        time.sleep(SLEEP_SECONDS)

    producer.flush()
    producer.close()
    print("Producer stopped cleanly.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Producer error: {exc}")
        sys.exit(1)
