import argparse
from kafka import KafkaConsumer

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", required=True)
    parser.add_argument("--bootstrap", default="localhost:29092")  # pour Mac/host
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="exo2-consumer",
        value_deserializer=lambda v: v.decode("utf-8", errors="replace"),
    )

    print(f"[OK] Listening topic={args.topic} bootstrap={args.bootstrap}")
    for msg in consumer:
        print(msg.value)

if __name__ == "__main__":
    main()

