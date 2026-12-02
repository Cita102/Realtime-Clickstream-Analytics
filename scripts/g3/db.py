"""Postgres connection for host-side tools (settings from the environment / `.env`) and a SQL-file runner."""
import os
from pathlib import Path

import psycopg2

PROJECT = Path(__file__).resolve().parents[2]


def _load_dotenv(path=Path(__file__).resolve().parents[2] / ".env"):
    """Load KEY=VALUE lines from the repository's .env into os.environ (existing variables win)."""
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_dotenv()

DSN = (f"host={os.environ.get('PG_HOST', 'localhost')} port={os.environ.get('PG_PORT', '5432')} "
       f"dbname={os.environ.get('PG_DATABASE', 'postgres')} user={os.environ.get('PG_USER', 'postgres')} "
       f"password={os.environ.get('PG_PASSWORD', '')}")


def connect():
    return psycopg2.connect(DSN)


def run_sql_file(conn, name):
    """Execute sql/<name> in one transaction (psycopg2 sends the whole file; $$ bodies are fine)."""
    sql = (PROJECT / "sql" / name).read_text(encoding="utf-8")
    with conn, conn.cursor() as cur:
        cur.execute(sql)
