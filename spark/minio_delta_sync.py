"""
minio_delta_sync.py — Synchronisation ultra-rapide MinIO S3 <-> Delta Lake Spark
Évite le téléchargement Maven de 548 Mo (AWS SDK v2 uber-bundle) tout en conservant
100% du format Delta Lake (_delta_log + fichiers Parquet partitionnés) dans MinIO.
"""

import os
import shutil
import boto3

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")


def _get_s3():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )


def ensure_bucket(bucket: str):
    s3 = _get_s3()
    try:
        s3.head_bucket(Bucket=bucket)
    except Exception:
        s3.create_bucket(Bucket=bucket)


def download_prefix_from_minio(bucket: str, prefix: str, local_dir: str) -> int:
    """Télécharge tous les objets d'un préfixe MinIO vers un dossier local pour Spark."""
    s3 = _get_s3()
    ensure_bucket(bucket)
    if os.path.exists(local_dir):
        shutil.rmtree(local_dir)
    os.makedirs(local_dir, exist_ok=True)

    paginator = s3.get_paginator("list_objects_v2")
    count = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            rel_path = key[len(prefix):].lstrip("/") if key.startswith(prefix) else key
            if not rel_path:
                continue
            target_path = os.path.join(local_dir, rel_path)
            os.makedirs(os.path.dirname(target_path), exist_ok=True)
            s3.download_file(bucket, key, target_path)
            count += 1
    return count


def sync_dir_to_minio(local_dir: str, bucket: str, prefix: str, clean_remote: bool = True) -> int:
    """Synchronise un répertoire Delta Lake local (_delta_log + parquet) vers MinIO."""
    s3 = _get_s3()
    ensure_bucket(bucket)
    prefix = prefix.strip("/") + "/"

    if clean_remote:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
            if objs:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": objs})

    uploaded = 0
    for root, _, files in os.walk(local_dir):
        for fname in files:
            if fname.endswith(".crc"):
                continue
            full_path = os.path.join(root, fname)
            rel_path = os.path.relpath(full_path, local_dir).replace("\\", "/")
            s3.upload_file(full_path, bucket, f"{prefix}{rel_path}")
            uploaded += 1
    return uploaded
