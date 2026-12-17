import io
import json
import logging
import os
import sys
import uuid
from datetime import date
from pathlib import Path

import boto3
import oracledb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingest.db import get_connection

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

TABLE_NAME = "staging.commandes_raw"
PREFIX_BASE = "landing/staging/commandes_raw"


def fetch_commandes_by_day(conn, target_date):
    """Récupère les lignes de staging.commandes_raw ingérées le jour target_date (AAAA-MM-JJ)."""
    cur = conn.cursor()
    cur.execute(
        f"""SELECT id,
                   source,
                   endpoint,
                   external_id,
                   TO_CHAR(ingested_at, 'YYYY-MM-DD"T"HH24:MI:SS.FF6TZH:TZM') AS ingested_at,
                   run_id,
                   payload,
                   payload_hash
            FROM {TABLE_NAME}
            WHERE TRUNC(ingested_at) = TO_DATE(:1, 'YYYY-MM-DD')
            ORDER BY id ASC""",
        [target_date],
    )

    columns = ["id", "source", "endpoint", "external_id", "ingested_at", "run_id", "payload", "payload_hash"]
    rows = []

    for row in cur.fetchall():
        payload_val = row[6]
        # Selon le driver Oracle, un champ JSON peut être retourné en dict ou en str
        if hasattr(payload_val, "read"):
            payload_str = payload_val.read()
        elif isinstance(payload_val, (dict, list)):
            payload_str = json.dumps(payload_val, sort_keys=True, default=str)
        else:
            payload_str = str(payload_val)

        rows.append([
            int(row[0]) if row[0] is not None else None,
            str(row[1]) if row[1] is not None else None,
            str(row[2]) if row[2] is not None else None,
            str(row[3]) if row[3] is not None else None,
            str(row[4]) if row[4] is not None else None,
            str(row[5]) if row[5] is not None else None,
            payload_str,
            str(row[7]) if row[7] is not None else None,
        ])

    cur.close()
    return pd.DataFrame(rows, columns=columns)


def get_minio_client():
    """Crée et renvoie un client S3 compatible MinIO."""
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
    )


def run(target_date=None):
    """Exporte un lot journalier en Parquet compressé snappy sur MinIO."""
    env_path = Path(__file__).resolve().parents[2] / ".env"
    load_dotenv(dotenv_path=env_path)

    if target_date is None:
        target_date = date.today().isoformat()

    export_run_id = str(uuid.uuid4())
    bucket = os.getenv("MINIO_BUCKET", "datalake")
    object_key = f"{PREFIX_BASE}/dt={target_date}/part-{export_run_id}.parquet"

    conn = get_connection()
    try:
        df = fetch_commandes_by_day(conn, target_date)
    finally:
        conn.close()

    if df.empty:
        logger.warning(f"Aucune ligne trouvée dans {TABLE_NAME} pour la date {target_date}")
        return

    # Conversion en table PyArrow et écriture Parquet en mémoire avec compression snappy
    table = pa.Table.from_pandas(df, preserve_index=False)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    parquet_bytes = buffer.getvalue()

    # Taille équivalente en CSV pour comparaison dans le README
    csv_bytes = df.to_csv(index=False).encode("utf-8")

    s3 = get_minio_client()
    s3.put_object(Bucket=bucket, Key=object_key, Body=parquet_bytes)

    logger.info(
        f"export_run={export_run_id} date={target_date} lignes={len(df)} "
        f"parquet_octets={len(parquet_bytes)} csv_octets={len(csv_bytes)} cle={bucket}/{object_key}"
    )


if __name__ == "__main__":
    date_arg = sys.argv[1] if len(sys.argv) > 1 else None
    run(date_arg)