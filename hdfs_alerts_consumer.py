
import argparse
import json
from kafka import KafkaConsumer
import subprocess


def hdfs_append_jsonline(country: str, city: str, json_line: str):
    # Dossier HDFS cible
    hdfs_dir = f"/hdfs-data/{country}/{city}"
    hdfs_file = f"{hdfs_dir}/alerts.json"

    # 1) mkdir -p dans HDFS
    subprocess.run(
        ["docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", hdfs_dir],
        check=True,
        capture_output=True,
        text=True
    )

    # 2) appendToFile (on envoie la ligne sur stdin)
    # NB: appendToFile crée le fichier s'il n'existe pas (comportement HDFS courant),
    # sinon il append.
    p = subprocess.run(
        ["docker", "exec", "-i", "namenode", "hdfs", "dfs", "-appendToFile", "-", hdfs_file],
        input=(json_line + "\n"),
        check=True,
        capture_output=True,
        text=True
    )
    return p


def is_alert(msg: dict) -> bool:
    w = msg.get("wind_alert_level")
    h = msg.get("heat_alert_level")
    return (w in ("level_1", "level_2")) or (h in ("level_1", "level_2"))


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
        group_id="exo7-hdfs-writer",
        value_deserializer=lambda v: v.decode("utf-8", errors="replace"),
    )

    print(f"[OK] Consuming {args.topic} and writing alerts to HDFS (/hdfs-data/{{country}}/{{city}}/alerts.json)")
    for record in consumer:
        raw = record.value
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            continue

        # city/country requis; fallback si absent
        country = (msg.get("country") or "Unknown").replace(" ", "_")
        city = (msg.get("city") or "Unknown").replace(" ", "_")

        if not is_alert(msg):
            continue

        # On écrit la ligne JSON brute (format JSONL)
        hdfs_append_jsonline(country, city, json.dumps(msg))
        print(f"[HDFS] {country}/{city} appended alert")


if __name__ == "__main__":
    main()
