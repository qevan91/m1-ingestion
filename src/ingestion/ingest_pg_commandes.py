import hashlib
import json
import logging
import os
import sys
import uuid
from datetime import datetime
from pathlib import Path

import oracledb
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingest.db import get_checkpoint, get_connection, save_checkpoint
from ingest.pg import fetch_commandes_batch

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

BATCH_SIZE = 500
TABLE_NAME = "staging.commandes_raw"


def store_commandes_batch(conn, source, rows, run_id):
    """Insère un lot de commandes dans staging.commandes_raw et commit."""
    inserees = 0
    doublons = 0
    cur = conn.cursor()
    endpoint = f"postgresql://{os.getenv('PG_HOST', 'localhost')}:{os.getenv('PG_PORT', '5432')}/{os.getenv('PG_DB', 'shop')}/commandes"

    for cmd_id, _, payload_obj in rows:
        external_id = str(cmd_id)
        # row_to_json renvoie déjà un dict en psycopg2, on normalise en JSON trié
        raw = json.dumps(payload_obj, sort_keys=True, default=str)
        payload_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()

        try:
            cur.execute(
                f"""INSERT INTO {TABLE_NAME}
                   (source, endpoint, external_id, run_id, payload, payload_hash)
                   VALUES (:1, :2, :3, :4, :5, :6)""",
                [source, endpoint, external_id, run_id, raw, payload_hash],
            )
            inserees += 1
        except oracledb.IntegrityError as e:
            if e.args[0].code == 1:
                doublons += 1
            else:
                raise

    conn.commit()
    return inserees, doublons


def run():
    """Exécute l'extraction incrémentale par watermark de PostgreSQL vers Oracle."""
    env_path = Path(__file__).resolve().parents[2] / ".env"
    load_dotenv(dotenv_path=env_path)

    source = os.getenv("PG_SOURCE", "pg_commandes")
    run_id = str(uuid.uuid4())

    pg_conn = get_pg_connection()
    ora_conn = get_connection()

    total_lues = 0
    total_inserees = 0
    total_doublons = 0

    try:
        checkpoint_raw = get_checkpoint(ora_conn, source)
        watermark = datetime.fromisoformat(checkpoint_raw) if checkpoint_raw else None

        while True:
            rows = fetch_commandes_batch(pg_conn, watermark, batch_size=BATCH_SIZE)
            if not rows:
                break

            total_lues += len(rows)
            inserees, doublons = store_commandes_batch(ora_conn, source, rows, run_id)
            total_inserees += inserees
            total_doublons += doublons

            # Le checkpoint prend le updated_at de la dernière ligne du lot, après le commit
            last_updated_at = rows[-1][1]
            watermark = last_updated_at
            save_checkpoint(ora_conn, source, last_updated_at.isoformat())
    finally:
        pg_conn.close()
        ora_conn.close()

    logger.info(f"run={run_id} lues={total_lues} insérées={total_inserees} doublons={total_doublons}")


if __name__ == "__main__":
    run()