"""
ML Gold Pipeline — FortiGate + Huawei
- Isolation Forest sur FortiGate (silver.fg_events_clean)
- Isolation Forest sur Huawei (huawei_silver.hw_events_clean)
- Classification LLM Ollama pour les deux sources
- Sans email alerts
- Compatible cluster Spark (spark-master:7077) et local[*]
"""

import requests
import json
import re
import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import LabelEncoder
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, hour, dayofweek, current_timestamp, count
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    LongType, FloatType
)
import os
import time as _t

# ═══════════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════════
MINIO_ENDPOINT   = "http://minio1:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
CATALOG_URI      = "http://iceberg-rest:8181"
WAREHOUSE        = "s3://iceberg/"
OLLAMA_URL       = "http://ollama:11434/api/generate"
OLLAMA_MODEL     = "llama3.2"

# Limite de lignes pour Isolation Forest (pandas)
# FortiGate : 500K, Huawei : toutes les lignes disponibles
FG_ML_LIMIT = 500_000
HW_ML_LIMIT = 0   # 0 = toutes les lignes


def fmt(seconds):
    seconds = int(seconds)
    h, r = divmod(seconds, 3600)
    m, s = divmod(r, 60)
    return f"{h}h {m:02d}m {s:02d}s" if h > 0 else f"{m}m {s:02d}s"


# ═══════════════════════════════════════════════════════════════════
# SPARK SESSION
# ═══════════════════════════════════════════════════════════════════

def build_spark():
    master = os.environ.get("SPARK_MASTER_URL", "local[*]")
    print(f"[SPARK] Mode : {master}")
    shuffle_p = "64" if "spark://" in master else "16"

    return (
        SparkSession.builder
        .master(master)
        .appName("ML-Gold-Pipeline-FG-HW")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.iceberg",       "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type",  "rest")
        .config("spark.sql.catalog.iceberg.uri",   CATALOG_URI)
        .config("spark.sql.catalog.iceberg.warehouse", WAREHOUSE)
        .config("spark.sql.catalog.iceberg.io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.iceberg.s3.endpoint",          MINIO_ENDPOINT)
        .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
        .config("spark.sql.catalog.iceberg.s3.access-key-id",     MINIO_ACCESS_KEY)
        .config("spark.sql.catalog.iceberg.s3.secret-access-key", MINIO_SECRET_KEY)
        .config("spark.sql.catalog.iceberg.s3.region",            "us-east-1")
        .config("spark.sql.catalog.iceberg.client.region",        "us-east-1")
        .config("spark.hadoop.fs.s3a.endpoint",   MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.shuffle.partitions", shuffle_p)
        .config("spark.sql.adaptive.enabled",   "true")
        .getOrCreate()
    )


# ═══════════════════════════════════════════════════════════════════
# TABLES GOLD ML
# ═══════════════════════════════════════════════════════════════════

def ensure_gold_ml_tables(spark):
    print("[ML] Création tables Gold_ML (FG + HW)...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.gold_ml")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.huawei_gold_ml")

    # FG anomaly scores
    spark.sql("""
        CREATE TABLE IF NOT EXISTS iceberg.gold_ml.fg_anomaly_scores (
            event_id        STRING,
            device_id       STRING,
            srcip           STRING,
            dstip           STRING,
            ts              TIMESTAMP,
            service         STRING,
            policyname      STRING,
            action          STRING,
            status          STRING,
            severity        INT,
            latency         FLOAT,
            sentbyte        BIGINT,
            rcvdbyte        BIGINT,
            total_bytes     BIGINT,
            anomaly_score   FLOAT,
            is_ml_anomaly   INT,
            rule_anomaly    INT,
            scored_at       TIMESTAMP
        ) USING iceberg PARTITIONED BY (days(ts))
    """)

    # FG log labels
    spark.sql("""
        CREATE TABLE IF NOT EXISTS iceberg.gold_ml.fg_log_labels (
            message_text    STRING,
            category        STRING,
            resume_fr       STRING,
            nb_occurrences  BIGINT,
            labeled_at      TIMESTAMP
        ) USING iceberg
    """)

    # HW anomaly scores
    spark.sql("""
        CREATE TABLE IF NOT EXISTS iceberg.huawei_gold_ml.hw_anomaly_scores (
            device_id       STRING,
            event_type      STRING,
            program         STRING,
            srcip           STRING,
            ts              TIMESTAMP,
            severity        INT,
            is_anomaly      INT,
            hour_of_day     INT,
            day_of_week     INT,
            anomaly_score   FLOAT,
            is_ml_anomaly   INT,
            rule_anomaly    INT,
            scored_at       TIMESTAMP
        ) USING iceberg PARTITIONED BY (days(ts))
    """)

    # HW log labels
    spark.sql("""
        CREATE TABLE IF NOT EXISTS iceberg.huawei_gold_ml.hw_log_labels (
            message_text    STRING,
            category        STRING,
            resume_fr       STRING,
            nb_occurrences  BIGINT,
            labeled_at      TIMESTAMP
        ) USING iceberg
    """)

    print("[ML] Tables Gold_ML prêtes")


# ═══════════════════════════════════════════════════════════════════
# ISOLATION FOREST — FORTIGATE
# ═══════════════════════════════════════════════════════════════════

def read_fg_silver(spark):
    print("[FG-ML] Lecture silver FortiGate...")
    limit_clause = f"LIMIT {FG_ML_LIMIT}" if FG_ML_LIMIT > 0 else ""
    df = spark.sql(f"""
        SELECT
            event_id, device_id, event_time AS ts,
            srcip, dstip, action, status, severity,
            is_anomaly AS rule_anomaly,
            latency, sentbyte, rcvdbyte, total_bytes,
            srcport, dstport, proto, service, policyname,
            message, vwlid, devtype, srchwvendor
        FROM iceberg.silver.fg_events_clean
        {limit_clause}
    """)
    n = df.count()
    if n == 0:
        raise RuntimeError("[FG-ML] Silver FortiGate vide — lance spark-batch d'abord")
    print(f"[FG-ML] {n:,} events chargés")
    return df


def run_fg_isolation_forest(df_spark):
    print("[FG-ML] Isolation Forest FortiGate...")

    df_feat = df_spark \
        .withColumn("hour_of_day", hour(col("ts"))) \
        .withColumn("day_of_week", dayofweek(col("ts")))

    df = df_feat.select(
        "event_id","device_id","srcip","dstip","ts",
        "service","policyname","action","status",
        "severity","latency","sentbyte","rcvdbyte",
        "total_bytes","srcport","dstport","proto",
        "vwlid","hour_of_day","day_of_week","rule_anomaly"
    ).toPandas()

    print(f"[FG-ML] {len(df):,} lignes en pandas")

    numeric_features = [
        "severity","latency","sentbyte","rcvdbyte",
        "total_bytes","srcport","dstport","proto",
        "vwlid","hour_of_day","day_of_week"
    ]

    le_action  = LabelEncoder()
    le_status  = LabelEncoder()
    le_service = LabelEncoder()

    df["action_enc"]  = le_action.fit_transform(df["action"].fillna("unknown"))
    df["status_enc"]  = le_status.fit_transform(df["status"].fillna("unknown"))
    df["service_enc"] = le_service.fit_transform(df["service"].fillna("unknown"))

    feature_cols = numeric_features + ["action_enc","status_enc","service_enc"]
    X = df[feature_cols].fillna(0).values

    print(f"[FG-ML] Entraînement Isolation Forest ({len(X):,} samples, {len(feature_cols)} features)...")
    model = IsolationForest(
        n_estimators=100,
        contamination=0.05,
        max_samples="auto",
        random_state=42,
        n_jobs=-1
    )
    model.fit(X)

    raw_scores  = model.decision_function(X)
    predictions = model.predict(X)
    min_s, max_s = raw_scores.min(), raw_scores.max()
    anomaly_score = 1 - (raw_scores - min_s) / (max_s - min_s + 1e-9)

    df["anomaly_score"] = anomaly_score.astype(float)
    df["is_ml_anomaly"] = (predictions == -1).astype(int)

    n_ml   = df["is_ml_anomaly"].sum()
    n_rule = df["rule_anomaly"].sum()
    pct_ml = 100 * n_ml / len(df) if len(df) > 0 else 0
    print(f"[FG-ML] Règles: {n_rule:,} anomalies | ML: {n_ml:,} ({pct_ml:.1f}%)")

    return df[[
        "event_id","device_id","srcip","dstip","ts",
        "service","policyname","action","status",
        "severity","latency","sentbyte","rcvdbyte",
        "total_bytes","anomaly_score","is_ml_anomaly","rule_anomaly"
    ]]


def write_fg_anomaly_scores(spark, df_pandas):
    print("[FG-ML] Écriture fg_anomaly_scores...")
    schema = StructType([
        StructField("event_id",      StringType()),
        StructField("device_id",     StringType()),
        StructField("srcip",         StringType()),
        StructField("dstip",         StringType()),
        StructField("ts",            StringType()),
        StructField("service",       StringType()),
        StructField("policyname",    StringType()),
        StructField("action",        StringType()),
        StructField("status",        StringType()),
        StructField("severity",      IntegerType()),
        StructField("latency",       FloatType()),
        StructField("sentbyte",      LongType()),
        StructField("rcvdbyte",      LongType()),
        StructField("total_bytes",   LongType()),
        StructField("anomaly_score", FloatType()),
        StructField("is_ml_anomaly", IntegerType()),
        StructField("rule_anomaly",  IntegerType()),
    ])
    df_pandas["ts"] = df_pandas["ts"].astype(str)
    df_spark = spark.createDataFrame(df_pandas, schema=schema)
    df_spark = df_spark \
        .withColumn("ts", col("ts").cast("timestamp")) \
        .withColumn("scored_at", current_timestamp())

    df_spark.coalesce(8).write.format("iceberg").mode("append") \
        .option("write.parquet.compression-codec","snappy") \
        .saveAsTable("iceberg.gold_ml.fg_anomaly_scores")
    print(f"[FG-ML] {len(df_pandas):,} scores écrits")


# ═══════════════════════════════════════════════════════════════════
# ISOLATION FOREST — HUAWEI
# ═══════════════════════════════════════════════════════════════════

def read_hw_silver(spark):
    print("[HW-ML] Lecture silver Huawei...")
    limit_clause = f"LIMIT {HW_ML_LIMIT}" if HW_ML_LIMIT > 0 else ""
    df = spark.sql(f"""
        SELECT
            device_id,
            event_time AS ts,
            event_type,
            program,
            srcip,
            severity,
            is_anomaly AS rule_anomaly,
            hour_of_day,
            day_of_week,
            username,
            session_id,
            message
        FROM iceberg.huawei_silver.hw_events_clean
        {limit_clause}
    """)
    n = df.count()
    if n == 0:
        raise RuntimeError("[HW-ML] Silver Huawei vide — lance spark-batch d'abord")
    print(f"[HW-ML] {n:,} events chargés")
    return df


def run_hw_isolation_forest(df_spark):
    """
    Isolation Forest Huawei.
    Features disponibles : severity, event_type encodé, program encodé,
    srcip hashé, hour_of_day, day_of_week, has_username, has_session.
    Pas de bytes ni latency (données Huawei ne les contiennent pas).
    """
    print("[HW-ML] Isolation Forest Huawei...")

    df = df_spark.select(
        "device_id","ts","event_type","program","srcip",
        "severity","hour_of_day","day_of_week",
        "username","session_id","rule_anomaly"
    ).toPandas()

    print(f"[HW-ML] {len(df):,} lignes en pandas")

    # Features binaires
    df["has_username"] = df["username"].notna().astype(int)
    df["has_session"]  = df["session_id"].notna().astype(int)

    # Hash IP → numérique stable
    df["srcip_hash"] = df["srcip"].fillna("0.0.0.0").apply(
        lambda ip: sum(int(x) for x in ip.split(".") if x.isdigit())
    )

    le_event   = LabelEncoder()
    le_program = LabelEncoder()
    le_device  = LabelEncoder()

    df["event_enc"]   = le_event.fit_transform(df["event_type"].fillna("Unknown"))
    df["program_enc"] = le_program.fit_transform(df["program"].fillna("unknown"))
    df["device_enc"]  = le_device.fit_transform(df["device_id"].fillna("0"))

    feature_cols = [
        "severity", "event_enc", "program_enc", "device_enc",
        "srcip_hash", "hour_of_day", "day_of_week",
        "has_username", "has_session"
    ]
    X = df[feature_cols].fillna(0).values

    print(f"[HW-ML] Entraînement Isolation Forest ({len(X):,} samples, {len(feature_cols)} features)...")
    model = IsolationForest(
        n_estimators=100,
        contamination=0.05,
        max_samples=min(len(X), 256_000),   # évite OOM sur très gros volumes
        random_state=42,
        n_jobs=-1
    )
    model.fit(X)

    raw_scores  = model.decision_function(X)
    predictions = model.predict(X)
    min_s, max_s = raw_scores.min(), raw_scores.max()
    anomaly_score = 1 - (raw_scores - min_s) / (max_s - min_s + 1e-9)

    df["anomaly_score"] = anomaly_score.astype(float)
    df["is_ml_anomaly"] = (predictions == -1).astype(int)

    n_ml   = df["is_ml_anomaly"].sum()
    n_rule = df["rule_anomaly"].sum()
    pct_ml = 100 * n_ml / len(df) if len(df) > 0 else 0
    print(f"[HW-ML] Règles: {n_rule:,} anomalies | ML: {n_ml:,} ({pct_ml:.1f}%)")

    return df[[
        "device_id","event_type","program","srcip","ts",
        "severity","rule_anomaly","hour_of_day","day_of_week",
        "anomaly_score","is_ml_anomaly"
    ]]


def write_hw_anomaly_scores(spark, df_pandas):
    print("[HW-ML] Écriture hw_anomaly_scores...")
    schema = StructType([
        StructField("device_id",     StringType()),
        StructField("event_type",    StringType()),
        StructField("program",       StringType()),
        StructField("srcip",         StringType()),
        StructField("ts",            StringType()),
        StructField("severity",      IntegerType()),
        StructField("is_anomaly",    IntegerType()),
        StructField("hour_of_day",   IntegerType()),
        StructField("day_of_week",   IntegerType()),
        StructField("anomaly_score", FloatType()),
        StructField("is_ml_anomaly", IntegerType()),
    ])
    df_pandas["ts"] = df_pandas["ts"].astype(str)
    # Renomme rule_anomaly → is_anomaly pour correspondre au schéma
    df_out = df_pandas.rename(columns={"rule_anomaly": "is_anomaly"})
    df_spark = spark.createDataFrame(df_out, schema=schema)
    df_spark = df_spark \
        .withColumn("ts", col("ts").cast("timestamp")) \
        .withColumn("rule_anomaly", col("is_anomaly")) \
        .withColumn("scored_at", current_timestamp())

    df_spark.coalesce(8).write.format("iceberg").mode("append") \
        .option("write.parquet.compression-codec","snappy") \
        .saveAsTable("iceberg.huawei_gold_ml.hw_anomaly_scores")
    print(f"[HW-ML] {len(df_pandas):,} scores écrits")


# ═══════════════════════════════════════════════════════════════════
# LLM CLASSIFICATION (FortiGate + Huawei)
# ═══════════════════════════════════════════════════════════════════

def classify_with_llm(df_spark, source="fg"):
    """
    Classifie les messages uniques via Ollama llama3.2.
    source = "fg" → catégories réseau FortiGate
    source = "hw" → catégories Huawei
    """
    print(f"[LLM-{source.upper()}] Classification des messages...")

    categories = {
        "fg": "VPN|Firewall|DNS|Auth|Performance|Traffic|DHCP|System|Unknown",
        "hw": "ARP|BGP|SSH|WLAN|SYS|DHCP|CLI|NETCONF|Performance|Unknown"
    }[source]

    msg_counts = df_spark.groupBy("message") \
        .agg(count("*").alias("nb_occurrences")) \
        .orderBy(col("nb_occurrences").desc()) \
        .toPandas()

    unique_messages = msg_counts["message"].tolist()[:50]
    print(f"[LLM-{source.upper()}] {len(unique_messages)} messages uniques à classifier")

    results = []
    for i, msg in enumerate(unique_messages):
        if not msg or str(msg).strip() == "":
            continue
        nb_occ = int(msg_counts.loc[msg_counts["message"] == msg, "nb_occurrences"].iloc[0])

        if i % 10 == 0:
            print(f"[LLM-{source.upper()}] {i}/{len(unique_messages)}...")

        prompt = f"""Expert réseau {"FortiGate" if source == "fg" else "Huawei"}. Analyse ce log et réponds UNIQUEMENT en JSON:

Message : "{msg}"

Format: {{"category": "<{categories}>", "resume_fr": "<max 15 mots>"}}"""

        llm_text = ""
        for attempt in range(2):
            try:
                resp = requests.post(
                    OLLAMA_URL,
                    json={
                        "model": OLLAMA_MODEL,
                        "prompt": prompt,
                        "stream": False,
                        "options": {"temperature": 0.1, "num_predict": 100}
                    },
                    timeout=30
                )
                resp.raise_for_status()
                llm_text = resp.json().get("response", "").strip()
                break
            except Exception:
                if attempt == 0:
                    _t.sleep(3)

        try:
            json_match = re.search(r'\{[^}]+\}', llm_text, re.DOTALL)
            if json_match:
                llm_text = json_match.group(0)
            parsed   = json.loads(llm_text)
            category = parsed.get("category", "Unknown")
            resume   = parsed.get("resume_fr", str(msg)[:50])
        except Exception:
            category = "Unknown"
            resume   = str(msg)[:50]

        results.append({
            "message_text":   msg,
            "category":       category,
            "resume_fr":      resume,
            "nb_occurrences": nb_occ
        })

    print(f"[LLM-{source.upper()}] {len(results)} messages classifiés")
    return pd.DataFrame(results)


def write_log_labels(spark, df_pandas, table):
    print(f"[LLM] Écriture {table}...")
    schema = StructType([
        StructField("message_text",   StringType()),
        StructField("category",       StringType()),
        StructField("resume_fr",      StringType()),
        StructField("nb_occurrences", LongType()),
    ])
    df_spark = spark.createDataFrame(df_pandas, schema=schema)
    df_spark = df_spark.withColumn("labeled_at", current_timestamp())
    df_spark.coalesce(4).write.format("iceberg").mode("overwrite") \
        .option("write.parquet.compression-codec","snappy") \
        .saveAsTable(table)
    print(f"[LLM] {len(df_pandas)} labels écrits → {table}")


# ═══════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    print("=" * 70)
    print("  ML GOLD PIPELINE — FortiGate + Huawei")
    print("=" * 70 + "\n")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    t_global = _t.time()

    ensure_gold_ml_tables(spark)

    # ── FortiGate ML ──────────────────────────────────────────────
    print("\n" + "-"*50)
    print("  FORTIGATE ML")
    print("-"*50)
    t0 = _t.time()
    try:
        df_fg_silver  = read_fg_silver(spark)
        df_fg_scores  = run_fg_isolation_forest(df_fg_silver)
        write_fg_anomaly_scores(spark, df_fg_scores)
        df_fg_labels  = classify_with_llm(df_fg_silver, source="fg")
        write_log_labels(spark, df_fg_labels, "iceberg.gold_ml.fg_log_labels")
        print(f"[TIMING] FortiGate ML : {fmt(_t.time()-t0)}")
    except RuntimeError as e:
        print(f"[SKIP] {e}")

    # ── Huawei ML ─────────────────────────────────────────────────
    print("\n" + "-"*50)
    print("  HUAWEI ML")
    print("-"*50)
    t0 = _t.time()
    try:
        df_hw_silver  = read_hw_silver(spark)
        df_hw_scores  = run_hw_isolation_forest(df_hw_silver)
        write_hw_anomaly_scores(spark, df_hw_scores)
        df_hw_labels  = classify_with_llm(df_hw_silver, source="hw")
        write_log_labels(spark, df_hw_labels, "iceberg.huawei_gold_ml.hw_log_labels")
        print(f"[TIMING] Huawei ML : {fmt(_t.time()-t0)}")
    except RuntimeError as e:
        print(f"[SKIP] {e}")

    print("\n" + "=" * 70)
    print("  ML PIPELINE TERMINÉ")
    print("  FG  → iceberg.gold_ml.fg_anomaly_scores")
    print("  FG  → iceberg.gold_ml.fg_log_labels")
    print("  HW  → iceberg.huawei_gold_ml.hw_anomaly_scores")
    print("  HW  → iceberg.huawei_gold_ml.hw_log_labels")
    print(f"  TEMPS TOTAL : {fmt(_t.time()-t_global)}")
    print("=" * 70 + "\n")

    spark.stop()
