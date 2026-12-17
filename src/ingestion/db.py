import os
import oracledb


def get_staging_connection():
    """Ouvre une connexion vers le schéma staging.

    Returns:
        oracledb.Connection 
        """
    return oracledb.connect(
        user=os.getenv("DB_USER", "staging"),
        password=os.getenv("DB_PASSWORD", "staging"),
        dsn=os.getenv("DB_DSN", "localhost:1521/FREEPDB1"),
    )


def get_integration_connection():
    """Ouvre une connexion vers le schéma integration.

    Returns:
        oracledb.Connection
    """
    return oracledb.connect(
        user=os.getenv("INT_DB_USER", "integration"),
        password=os.getenv("INT_DB_PASSWORD", "integration"),
        dsn=os.getenv("DB_DSN", "localhost:1521/FREEPDB1"),
    )