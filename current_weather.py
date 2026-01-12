import argparse
import json
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer


def fetch_current_weather(lat: float, lon: float) -> dict:
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "current_weather": "true",
    }
    r = requests.get(url, params=params, timeout=10)
    r.raise_for_status()
    data = r.json()

    cw = data.get("current_weather") or {}
    return {
        "source": "open-meteo",
        "latitude": lat,
        "longitude": lon,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "current_weather": cw,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--latitude", type=float, required=True)
    parser.add_argument("--longitude", type=float, required=True)
    parser.add_argument("--topic", default="weather_stream")
    parser.add_argument("--bootstrap", default="localhost:29092")  # host/mac
    parser.add_argument("--interval", type=int, default=10)        # seconds
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
    )

    print(f"[OK] Producing to topic={args.topic} every {args.interval}s (bootstrap={args.bootstrap})")

    while True:
        try:
            payload = fetch_current_weather(args.latitude, args.longitude)
            producer.send(args.topic, value=payload)
            producer.flush()
            print("sent:", payload)
        except Exception as e:
            print("[ERROR]", repr(e))
        time.sleep(args.interval)


if __name__ == "__main__":
    main()

