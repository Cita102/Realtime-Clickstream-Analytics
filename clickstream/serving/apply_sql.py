"""Apply sql/ddl.sql then sql/reports.sql (both idempotent) and list the resulting objects.

Usage (from the repository root):  python -m clickstream.serving.apply_sql
"""
from clickstream.db import connect, run_sql_file


def main():
    conn = connect()
    for f in ("ddl.sql", "reports.sql"):
        run_sql_file(conn, f)
        print(f"applied sql/{f}")
    with conn.cursor() as cur:
        cur.execute("""SELECT c.relname, pg_get_constraintdef(k.oid)
                       FROM pg_class c JOIN pg_constraint k ON k.conrelid = c.oid AND k.contype = 'p'
                       JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'public'
                       ORDER BY 1""")
        for t, pk in cur.fetchall():
            print(f"  table {t:<32} {pk}")
        cur.execute("""SELECT p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')'
                       FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace AND n.nspname = 'public'
                       ORDER BY 1""")
        for (f,) in cur.fetchall():
            print(f"  function {f}")
    conn.close()


if __name__ == "__main__":
    main()
