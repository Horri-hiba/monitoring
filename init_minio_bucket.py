#!/usr/bin/env python3
"""
Initialise MinIO: cree les buckets pour FortiGate + Huawei

Retry robuste : le cluster MinIO distribue (4 noeuds) met
du temps a se former meme apres que les healthchecks passent.
On attend jusqu'a 150s (30 tentatives x 5s) avant d'abandonner.
"""
import boto3
from botocore.client import Config
import time
import sys

MINIO_ENDPOINT   = "http://minio1:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

BUCKETS = [
    "iceberg",
]


def get_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(
            signature_version="s3v4",
            connect_timeout=5,
            read_timeout=5,
            retries={"max_attempts": 1}
        ),
        region_name="us-east-1",
    )


def wait_for_minio(max_retries=30, delay=5):
    """
    Attend que le cluster MinIO soit vraiment operationnel.
    list_buckets() est le test le plus fiable : il echoue si le
    cluster n'est pas encore forme meme si les ports repondent.
    """
    print(f"[MinIO] Attente cluster MinIO (max {max_retries * delay}s)...")
    for i in range(max_retries):
        try:
            s3 = get_client()
            s3.list_buckets()
            print(f"[MinIO] Cluster pret ! ({i + 1} tentative(s))")
            return s3
        except Exception as e:
            elapsed = (i + 1) * delay
            print(f"[MinIO] {elapsed}s - pas encore pret : {type(e).__name__}")
            time.sleep(delay)

    print(f"[MinIO] ERREUR : cluster non disponible apres {max_retries * delay}s")
    sys.exit(1)


def create_buckets(s3):
    try:
        existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    except Exception as e:
        print(f"[MinIO] Impossible de lister les buckets : {e}")
        sys.exit(1)

    for bucket in BUCKETS:
        if bucket not in existing:
            try:
                s3.create_bucket(Bucket=bucket)
                print(f"[MinIO] Bucket '{bucket}' cree")
            except Exception as e:
                print(f"[MinIO] Erreur creation '{bucket}' : {e}")
                sys.exit(1)
        else:
            print(f"[MinIO] Bucket '{bucket}' existe deja")

    print("[MinIO] Initialisation terminee")


if __name__ == "__main__":
    s3 = wait_for_minio(max_retries=30, delay=5)
    create_buckets(s3)