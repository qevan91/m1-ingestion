import os
import psycopg2


def get_pg_connection():
    """Ouvre et renvoie une connexion à la base PostgreSQL."""
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=os.getenv("PG_PORT", "5432"),
        dbname=os.getenv("PG_DB", "shop"),
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
    )


def fetch_commandes_batch(conn, watermark, batch_size=500):
    """Lit un lot de commandes modifiées après le watermark, triées par updated_at puis id."""
    cur = conn.cursor()

    if watermark is None:
        cur.execute(
            """SELECT id, updated_at, row_to_json(commandes)
               FROM commandes
               ORDER BY updated_at ASC, id ASC
               LIMIT %s""",
            [batch_size],
        )
    else:
        cur.execute(
            """SELECT id, updated_at, row_to_json(commandes)
               FROM commandes
               WHERE updated_at > %s
               ORDER BY updated_at ASC, id ASC
               LIMIT %s""",
            [watermark, batch_size],
        )

    rows = cur.fetchall()
    cur.close()
    return rows