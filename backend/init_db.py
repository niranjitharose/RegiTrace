"""Create the RegiTrace database (if missing) and apply db/schema.sql.

Run from the backend folder:   python init_db.py
Safe to run again: it never deletes data.
"""
import os
import sys
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg import sql

HERE = Path(__file__).parent
load_dotenv(HERE / ".env")

HOST = os.getenv("PGHOST", "localhost")
PORT = os.getenv("PGPORT", "5432")
USER = os.getenv("PGUSER", "postgres")
PASSWORD = os.getenv("PGPASSWORD", "")
DBNAME = os.getenv("PGDATABASE", "regitrace")

EXPECTED = ["adverse_events", "audit_log", "audits", "findings", "publications", "published_outcomes",
            "registered_outcomes", "reviews", "trial_publications", "trials", "users"]


def connect(dbname, **kw):
    return psycopg.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, dbname=dbname, **kw)


def main():
    if not PASSWORD or PASSWORD.startswith("put_your"):
        sys.exit("No password found. Copy .env.example to .env and put your PostgreSQL password in it.")

    # 1. create the database if it does not exist
    try:
        with connect("postgres", autocommit=True) as admin:
            exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DBNAME,)).fetchone()
            if exists:
                print(f"Database '{DBNAME}' already exists.")
            else:
                admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(DBNAME)))
                print(f"Created database '{DBNAME}'.")
    except psycopg.OperationalError as e:
        text = str(e)
        if "password authentication failed" in text:
            hint = "The password in .env does not match the one you set when installing PostgreSQL."
        elif "refused" in text or "could not connect" in text:
            hint = "PostgreSQL is not running or is on a different port. Check Services for 'postgresql'."
        else:
            hint = "See the message above."
        sys.exit(f"Could not connect to PostgreSQL.\n{hint}\n\nDetails: {text}")

    # 2. apply the schema
    schema = (HERE / "db" / "schema.sql").read_text(encoding="utf-8")
    with connect(DBNAME) as conn:
        conn.execute(schema)
        found = [r[0] for r in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1")]

    print("\nTables in the database:")
    for name in EXPECTED:
        print(f"  [{'x' if name in found else ' '}] {name}")
    missing = [n for n in EXPECTED if n not in found]
    if missing:
        sys.exit(f"\nMissing tables: {', '.join(missing)}")
    print(f"\nAll {len(EXPECTED)} tables are ready.")


if __name__ == "__main__":
    main()
