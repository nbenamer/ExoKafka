import argparse
from kafka import KafkaConsumer

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="weather_transformed")
    parser.add_argument("--bootstrap", default="localhost:29092")  # Mac/host
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="exo5-consumer",
        value_deserializer=lambda v: v.decode("utf-8", errors="replace"),
    )

    print(f"[OK] Listening {args.topic} on {args.bootstrap}")
    for msg in consumer:
        print(msg.value)

if __name__ == "__main__":
    main()
