"""Idempotent metadata provisioning on the existing PostgreSQL instance."""
import os
import sys

import psycopg2
from psycopg2 import sql

ROLE = "fleet_superset"
DATABASE = "superset_meta"


def main():
    password = os.environ["SUPERSET_META_PASSWORD"]
    if len(password) < 16 or password == os.environ["POSTGRES_PASSWORD"]:
        raise ValueError("Use a separate metadata password of at least 16 characters")
    operational = os.environ["POSTGRES_DB"]
    if operational == DATABASE or os.environ["POSTGRES_USER"] == ROLE:
        raise ValueError("Operational and metadata identities must differ")

    conn = psycopg2.connect(host="postgres", port=5432, dbname=operational,
                            user=os.environ["POSTGRES_USER"],
                            password=os.environ["POSTGRES_PASSWORD"], connect_timeout=10)
    try:
        conn.autocommit = True  # CREATE DATABASE cannot run in a transaction.
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(404, 1)")
            cur.execute("""SELECT rolcanlogin, rolsuper, rolcreaterole, rolcreatedb,
                           rolreplication, rolbypassrls
                           FROM pg_roles WHERE rolname=%s""", (ROLE,))
            existing = cur.fetchone()
            if existing is None:
                cur.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD %s").format(sql.Identifier(ROLE)),
                            (password,))
            elif existing != (True, False, False, False, False, False):
                raise RuntimeError("Existing metadata role has unexpected privileges")
            cur.execute("""SELECT count(*) FROM pg_auth_members m JOIN pg_roles r ON r.oid=m.member
                           WHERE r.rolname=%s""", (ROLE,))
            if cur.fetchone()[0] != 0:
                raise RuntimeError("Metadata role must not inherit other roles")
            cur.execute("SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname=%s", (DATABASE,))
            owner = cur.fetchone()
            if owner is None:
                cur.execute(sql.SQL("CREATE DATABASE {} OWNER {}").format(
                    sql.Identifier(DATABASE), sql.Identifier(ROLE)))
            elif owner[0] != ROLE:
                raise RuntimeError("Existing metadata database has unexpected owner")
            cur.execute(sql.SQL("REVOKE ALL PRIVILEGES ON DATABASE {} FROM PUBLIC").format(
                sql.Identifier(DATABASE)))
    finally:
        conn.close()  # releases lock

    # Never overwrite an existing role password; validate the configured one.
    conn = psycopg2.connect(host="postgres", port=5432, dbname=DATABASE,
                            user=ROLE, password=password, connect_timeout=10)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database(), current_user")
            if cur.fetchone() != (DATABASE, ROLE):
                raise RuntimeError("Incorrect metadata connection")
    finally:
        conn.close()
    print("PASS: dedicated Superset metadata database and restricted owner", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Avoid printing DSNs or passwords.
        print(f"Metadata provisioning failed: {type(exc).__name__}", file=sys.stderr)
        raise SystemExit(1)
