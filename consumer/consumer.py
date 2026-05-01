import json
import os
import signal
import sys
from datetime import datetime

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094"
).split(",")
TOPIC = os.getenv("KAFKA_TOPIC", "driver-locations")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "location-processor-group")

running = True
location_cache = {}


def handle_shutdown(signum, frame):
    global running
    running = False
    print(f"Received signal {signum}. Shutting down consumer...")


def parse_message(raw):
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None


def main():
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda value: value.decode("utf-8", errors="ignore"),
        key_deserializer=lambda key: key.decode("utf-8") if key else None,
    )

    print(
        f"Consumer started for topic '{TOPIC}' with group '{GROUP_ID}'. Waiting for location updates..."
    )

    while running:
        message_pack = consumer.poll(timeout_ms=1000, max_records=100)
        for _, records in message_pack.items():
            for record in records:
                payload = parse_message(record.value)
                if payload is None:
                    print(f"[WARN] Skipping invalid payload: {record.value}")
                    continue

                driver_id = payload.get("driver_id") or record.key or "unknown-driver"
                location_cache[driver_id] = {
                    "latitude": payload.get("latitude"),
                    "longitude": payload.get("longitude"),
                    "timestamp": payload.get("timestamp"),
                    "speed": payload.get("speed"),
                    "partition": record.partition,
                    "offset": record.offset,
                    "processed_at": datetime.utcnow().isoformat() + "Z",
                }

                latest = location_cache[driver_id]
                print(
                    "[CONSUMER] "
                    f"driver={driver_id} "
                    f"lat={latest['latitude']} lon={latest['longitude']} "
                    f"speed={latest['speed']} partition={latest['partition']} offset={latest['offset']}"
                )
                print(f"[WEBSOCKET-SIM] Pushing update to rider for {driver_id}")

    consumer.close()
    print("Consumer stopped cleanly.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Consumer error: {exc}")
        sys.exit(1)
