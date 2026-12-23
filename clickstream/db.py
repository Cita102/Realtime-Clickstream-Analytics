"""Postgres connection for host-side tools (settings from the environment / `.env`) and a SQL-file runner."""
import psycopg2

from clickstream.settings import PG_DSN, PROJECT


def connect():
    return psycopg2.connect(PG_DSN)


def run_sql_file(conn, name):
    """Execute sql/<name> in one transaction (psycopg2 sends the whole file; $$ bodies are fine)."""
    sql = (PROJECT / "sql" / name).read_text(encoding="utf-8")
    with conn, conn.cursor() as cur:
        cur.execute(sql)
