import argparse
import json
from datetime import date, timedelta
import requests
from kafka import KafkaProducer
import subprocess

def geocode_city(city: str, country_code=None):

    url = "https://geocoding-api.open-meteo.com/v1/search"
    params = {"name": city, "count": 1, "language": "en", "format": "json"}
    if country_code and len(country_code) == 2:
        params["country_code"] = country_code.upper()
    r = requests.get(url, params=params, timeout=15)
    r.raise_for_status()
    results = (r.json().get("results") or [])
    if not results:
        raise ValueError(f"No geocoding result for city={city} country={country_code}")
    best = results[0]
    return {
        "city": best.get("name"),
        "country": best.get("country"),
        "country_code": best.get("country_code"),
        "latitude": best.get("latitude"),
        "longitude": best.get("longitude"),
        "timezone": best.get("timezone"),
    }

def fetch_archive(lat: float, lon: float, start: str, end: str):
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": start,
        "end_date": end,
        # hourly = grosse série, daily = plus léger. On part sur daily (plus stable).
        "daily": "temperature_2m_max,temperature_2m_min,windspeed_10m_max,precipitation_sum",
        "timezone": "UTC",
    }
    r = requests.get(url, params=params, timeout=60)
    r.raise_for_status()
    return r.json()

def hdfs_put_jsonl(hdfs_path: str, lines: list[str]) -> bool:
    """
    Essaie d'écrire dans HDFS via le conteneur namenode.
    Retourne True si OK, False sinon (ex: namenode pas lancé).
    """
    try:
        # mkdir -p
        subprocess.run(
            ["docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", hdfs_path.rsplit("/", 1)[0]],
            check=True, capture_output=True, text=True
        )
        # appendToFile (crée/append)
        p = subprocess.run(
            ["docker", "exec", "-i", "namenode", "hdfs", "dfs", "-appendToFile", "-", hdfs_path],
            input="".join([l + "\n" for l in lines]),
            check=True, capture_output=True, text=True
        )
        return True
    except Exception:
        return False

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--city", required=True)
    parser.add_argument("--country", default=None, help="Code pays (FR, US, ...)")
    parser.add_argument("--years", type=int, default=10)
    parser.add_argument("--topic", default="weather_history_raw")
    parser.add_argument("--bootstrap", default="localhost:29092")
    args = parser.parse_args()

    geo = geocode_city(args.city, args.country)
    lat, lon = float(geo["latitude"]), float(geo["longitude"])

    end_d = date.today() - timedelta(days=1)
    start_d = date(end_d.year - args.years, end_d.month, end_d.day)

    data = fetch_archive(lat, lon, start_d.isoformat(), end_d.isoformat())

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
    )

    # On transforme le JSON "daily" en lignes (1 ligne = 1 jour)
    daily = data.get("daily") or {}
    times = daily.get("time") or []

    lines = []
    for i, day in enumerate(times):
        record = {
            "city": geo["city"],
            "country": geo["country"],
            "country_code": geo.get("country_code"),
            "latitude": lat,
            "longitude": lon,
            "day": day,
            "temperature_2m_max": (daily.get("temperature_2m_max") or [None])[i],
            "temperature_2m_min": (daily.get("temperature_2m_min") or [None])[i],
            "windspeed_10m_max": (daily.get("windspeed_10m_max") or [None])[i],
            "precipitation_sum": (daily.get("precipitation_sum") or [None])[i],
            "source": "open-meteo-archive",
        }
        lines.append(json.dumps(record))

    # 1) Kafka (brut, mais déjà par jour)
    for l in lines[:5]:
        # on montre 5 exemples
        print("[sample]", l)

    for l in lines:
        producer.send(args.topic, value=json.loads(l))
    producer.flush()
    print(f"[OK] sent {len(lines)} daily records to Kafka topic={args.topic}")

    # 2) HDFS (structure demandée)
    # L'énoncé dit : /hdfs-data/{country}/{city}/weather_history_raw
    country = (geo["country"] or "Unknown").replace(" ", "_")
    city = (geo["city"] or "Unknown").replace(" ", "_")
    hdfs_file = f"/hdfs-data/{country}/{city}/weather_history_raw/history.jsonl"

    ok = hdfs_put_jsonl(hdfs_file, lines)
    if ok:
        print(f"[OK] wrote to HDFS: {hdfs_file}")
    else:
        # fallback local
        local_path = f"./history_{country}_{city}.jsonl"
        with open(local_path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        print(f"[WARN] HDFS not available -> wrote local file: {local_path}")

if __name__ == "__main__":
    main()
