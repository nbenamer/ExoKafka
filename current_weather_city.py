import argparse
import json
import time
from datetime import datetime, timezone
from typing import Optional
import requests
from kafka import KafkaProducer


def geocode_city(city: str, country: Optional[str] = None) -> dict:
    """
    Open-Meteo Geocoding API
    https://open-meteo.com/en/docs/geocoding-api
    """
    url = "https://geocoding-api.open-meteo.com/v1/search"
    params = {"name": city, "count": 1, "language": "en", "format": "json"}
    if country:
        # Open-Meteo accepte country_code (ex: FR), pas forcément "France"
        # Donc on le passe seulement si l'utilisateur fournit un code (FR, US, etc.)
        # Si tu mets "France", ça ne filtrera pas comme tu crois.
        if len(country) == 2:
            params["country_code"] = country.upper()

    r = requests.get(url, params=params, timeout=10)
    r.raise_for_status()
    data = r.json()

    results = data.get("results") or []
    if not results:
        raise ValueError(f"No geocoding result for city='{city}' country='{country}'")

    best = results[0]
    return {
        "name": best.get("name"),
        "country": best.get("country"),
        "country_code": best.get("country_code"),
        "latitude": best.get("latitude"),
        "longitude": best.get("longitude"),
        "timezone": best.get("timezone"),
    }


def fetch_current_weather(lat: float, lon: float) -> dict:
    url = "https://api.open-meteo.com/v1/forecast"
    params = {"latitude": lat, "longitude": lon, "current_weather": "true"}
    r = requests.get(url, params=params, timeout=10)
    r.raise_for_status()
    data = r.json()
    return data.get("current_weather") or {}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--city", required=True, help="ex: Paris")
    parser.add_argument("--country", required=False, help="ex: FR (recommandé) ou France")
    parser.add_argument("--topic", default="weather_stream")
    parser.add_argument("--bootstrap", default="localhost:29092")  # Mac/host
    parser.add_argument("--interval", type=int, default=10)
    args = parser.parse_args()

    geo = geocode_city(args.city, args.country)
    lat, lon = float(geo["latitude"]), float(geo["longitude"])

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
    )

    print(f"[OK] city={geo['name']} country={geo['country']} ({geo.get('country_code')}) lat={lat} lon={lon}")
    print(f"[OK] Producing to topic={args.topic} every {args.interval}s (bootstrap={args.bootstrap})")

    while True:
        try:
            cw = fetch_current_weather(lat, lon)
            payload = {
                "source": "open-meteo",
                "city": geo["name"],
                "country": geo["country"],
                "country_code": geo.get("country_code"),
                "latitude": lat,
                "longitude": lon,
                "event_time": datetime.now(timezone.utc).isoformat(),
                "current_weather": cw,
            }
            producer.send(args.topic, value=payload)
            producer.flush()
            print("sent:", payload)
        except Exception as e:
            print("[ERROR]", repr(e))

        time.sleep(args.interval)


if __name__ == "__main__":
    main()
