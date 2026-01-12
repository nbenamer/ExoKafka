import json
import time
from datetime import datetime
import streamlit as st
import pandas as pd
from kafka import KafkaConsumer
import subprocess

st.set_page_config(page_title="Weather Dashboard", layout="wide")

BOOTSTRAP = "localhost:29092"
TOPIC_RT = "weather_transformed"
TOPIC_ANOM = "weather_anomalies"

COUNTRY = "France"
CITY = "Paris"
HDFS_BASE = f"/hdfs-data/{COUNTRY}/{CITY}"

def hdfs_ls(path: str):
    cmd = ["docker", "exec", "-i", "namenode", "hdfs", "dfs", "-ls", path]
    p = subprocess.run(cmd, capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr

def hdfs_cat(path: str, n=200):
    cmd = ["docker", "exec", "-i", "namenode", "hdfs", "dfs", "-cat", path]
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        return None, p.stderr
    lines = p.stdout.splitlines()[:n]
    return "\n".join(lines), None

def read_part_file(folder: str):
    # folder = .../profile.json or month=1 etc.
    code, out, err = hdfs_ls(folder)
    if code != 0:
        return None, err
    part = None
    for line in out.splitlines():
        if "/part-" in line:
            part = line.split()[-1]
            break
    if not part:
        return None, "No part file found"
    content, e = hdfs_cat(part, n=5000)
    return content, e

def kafka_tail(topic: str, max_msgs=20, timeout=2):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        consumer_timeout_ms=timeout*1000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    msgs = []
    for msg in consumer:
        msgs.append(msg.value)
        if len(msgs) >= max_msgs:
            break
    consumer.close()
    return msgs

st.title("🌦️ Weather Dashboard (Kafka + Spark + HDFS)")

tab1, tab2, tab3, tab4 = st.tabs(["Temps réel", "Historique", "Profils saisonniers", "Anomalies"])

with tab1:
    st.subheader("Derniers messages temps réel (weather_transformed)")
    if st.button("Rafraîchir (temps réel)"):
        msgs = kafka_tail(TOPIC_RT, max_msgs=30)
        st.write(f"{len(msgs)} messages lus")
        if msgs:
            st.dataframe(pd.DataFrame(msgs))
        else:
            st.info("Aucun message (vérifie que tes producteurs tournent)")

with tab2:
    st.subheader("Historique brut (HDFS weather_history_raw)")
    hist_path = f"{HDFS_BASE}/weather_history_raw/history.jsonl"
    if st.button("Charger historique (200 lignes)"):
        content, err = hdfs_cat(hist_path, n=200)
        if err:
            st.error(err)
        else:
            rows = [json.loads(l) for l in content.splitlines() if l.strip()]
            st.dataframe(pd.DataFrame(rows))

with tab3:
    st.subheader("Profil saisonnier (Exo 11)")
    seasonal_base = f"{HDFS_BASE}/seasonal_profile"
    if st.button("Charger seasonal_profile"):
        # on lit month=1..12 et on concat
        all_rows = []
        for m in range(1, 13):
            folder = f"{seasonal_base}/month={m}"
            content, err = read_part_file(folder)
            if err:
                st.warning(f"month={m}: {err}")
                continue
            for line in content.splitlines():
                if line.strip():
                    all_rows.append(json.loads(line))
        if all_rows:
            df = pd.DataFrame(all_rows).sort_values("month")
            st.dataframe(df)
        else:
            st.info("Aucune donnée seasonal_profile trouvée")

    st.subheader("Profil enrichi (Exo 12)")
    enriched_folder = f"{HDFS_BASE}/seasonal_profile_enriched/2026/profile.json"
    if st.button("Charger seasonal_profile_enriched"):
        content, err = read_part_file(enriched_folder)
        if err:
            st.error(err)
        else:
            rows = [json.loads(l) for l in content.splitlines() if l.strip()]
            st.dataframe(pd.DataFrame(rows).sort_values("month"))

with tab4:
    st.subheader("Anomalies (Kafka + HDFS)")
    colA, colB = st.columns(2)

    with colA:
        st.markdown("**Kafka : weather_anomalies (dernier état)**")
        if st.button("Lire anomalies Kafka"):
            msgs = kafka_tail(TOPIC_ANOM, max_msgs=50)
            if msgs:
                st.dataframe(pd.DataFrame(msgs))
            else:
                st.info("Aucune anomalie dans Kafka (possible si seuils stricts / pas d'exo anomalies lancé)")

    with colB:
        st.markdown("**HDFS : anomalies (fichiers)**")
        if st.button("Lister anomalies HDFS"):
            code, out, err = hdfs_ls(f"{HDFS_BASE}/anomalies")
            if code != 0:
                st.info("Pas de dossier anomalies dans HDFS (normal si tu n'as pas fait l'exo anomalies).")
            else:
                st.code(out)

