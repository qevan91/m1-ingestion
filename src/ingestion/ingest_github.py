import logging
import os
import sys
import uuid
from pathlib import Path

import requests
from dotenv import load_dotenv

# Permet d'importer les modules du dossier ingest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingest.db import get_checkpoint, get_connection, save_checkpoint
from ingest.http import fetch_pages
from ingest.store import store_items

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def run():
    """Assemble la récupération API, le stockage en base et le checkpoint."""
    env_path = Path(__file__).resolve().parents[2] / ".env"
    load_dotenv(dotenv_path=env_path)

    source = os.environ["GITHUB_SOURCE"]
    base_url = os.environ["GITHUB_URL"]
    token = os.getenv("GITHUB_TOKEN")

    run_id = str(uuid.uuid4())
    session = requests.Session()
    if token:
        session.headers["Authorization"] = f"Bearer {token}"

    conn = get_connection()
    total_lus = 0
    total_inserees = 0
    total_doublons = 0

    try:
        last_checkpoint = get_checkpoint(conn, source)
        start_url = last_checkpoint or base_url

        for page_url, issues in fetch_pages(session, start_url):
            total_lus += len(issues)

            inserees, doublons = store_items(
                conn=conn,
                table_name="github_issues_raw",
                source=source,
                endpoint=page_url,
                items=issues,
                id_field="number",
                run_id=run_id,
            )
            total_inserees += inserees
            total_doublons += doublons

            # Sauvegarde du checkpoint uniquement après le commit de la page
            save_checkpoint(conn, source, page_url)

        # Réinitialise le checkpoint une fois toutes les pages traitées
        save_checkpoint(conn, source, base_url)
    finally:
        conn.close()
        session.close()

    logger.info(f"run={run_id} lus={total_lus} insérées={total_inserees} doublons={total_doublons}")


if __name__ == "__main__":
    run()