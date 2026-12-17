#!/usr/bin/env python3
import json
import sqlite3
from datetime import date, datetime, time
from decimal import Decimal

from psycopg2.extras import Range
import psycopg2

PG = dict(host="localhost", port=5432,
          dbname="demo", user="postgres", password="postgresql")
SCHEMA = "bookings"          # <-- имя схемы, где лежат таблицы
SQLITE_PATH = "out.db"
BATCH = 2000

TYPE_MAP = {
    "smallint": "INTEGER", "integer": "INTEGER", "bigint": "INTEGER",
    "boolean": "INTEGER",
    "real": "REAL", "double precision": "REAL",
    "numeric": "REAL", "decimal": "REAL", "money": "REAL",
    "uuid": "TEXT", "json": "TEXT", "jsonb": "TEXT", "xml": "TEXT",
    "bytea": "BLOB",
}

def pg_type_to_sqlite(t):
    t = t.lower()
    if t in TYPE_MAP:
        return TYPE_MAP[t]
    if t.endswith("[]"):
        return "TEXT"
    return "TEXT"

def convert(value):
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Range):
        return str(value)          # "[2026-08-01 12:00:00+03, ...)" — обычный текст
    if isinstance(value, memoryview):
        return bytes(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return value


def get_tables(cur):
    cur.execute("""
        SELECT table_name FROM information_schema.tables
        WHERE table_schema = %s AND table_type = 'BASE TABLE'
        ORDER BY table_name
    """, (SCHEMA,))
    return [r[0] for r in cur.fetchall()]

def get_columns(cur, table):
    cur.execute("""
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
    """, (SCHEMA, table))
    return cur.fetchall()

def get_pk(cur, table):
    cur.execute("""
        SELECT a.attname
        FROM pg_index i
        JOIN pg_attribute a
          ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        WHERE i.indrelid = %s::regclass AND i.indisprimary
    """, (f'"{SCHEMA}"."{table}"',))
    return [r[0] for r in cur.fetchall()]

def create_table(sq, table, columns, pk):
    cols = []
    for name, dtype, nullable in columns:
        part = f'"{name}" {pg_type_to_sqlite(dtype)}'
        if nullable == "NO" and name not in pk:
            part += " NOT NULL"
        cols.append(part)
    if pk:
        cols.append("PRIMARY KEY (" + ", ".join(f'"{c}"' for c in pk) + ")")
    sq.execute(f'CREATE TABLE "{table}" ({", ".join(cols)})')

def copy_table(pg_cur, sq, table, columns):
    names = ", ".join(f'"{c[0]}"' for c in columns)
    marks = ", ".join("?" * len(columns))
    pg_cur.execute(f'SELECT {names} FROM "{SCHEMA}"."{table}"')
    total = 0
    while True:
        rows = pg_cur.fetchmany(BATCH)
        if not rows:
            break
        sq.executemany(
            f'INSERT INTO "{table}" ({names}) VALUES ({marks})',
            [[convert(v) for v in r] for r in rows],
        )
        total += len(rows)
    return total

def main():
    pg = psycopg2.connect(**PG)
    pg.set_session(readonly=True)
    sq = sqlite3.connect(SQLITE_PATH)
    sq.execute("PRAGMA foreign_keys = OFF")
    pg_cur = pg.cursor()

    tables = get_tables(pg_cur)
    print(f"Найдено таблиц: {len(tables)} — {', '.join(tables)}\n")

    for table in tables:
        columns = get_columns(pg_cur, table)
        pk = get_pk(pg_cur, table)
        create_table(sq, table, columns, pk)
        sq.commit()
        n = copy_table(pg_cur, sq, table, columns)
        sq.commit()
        print(f"{table}: перенесено {n} строк")

    print("\nПроверка:")
    for table in tables:
        sq.execute(f'SELECT COUNT(*) FROM "{table}"')
        sqlite_cnt = sq.fetchone()[0]
        pg_cur.execute(f'SELECT COUNT(*) FROM "{SCHEMA}"."{table}"')
        pg_cnt = pg_cur.fetchone()[0]
        status = "OK" if sqlite_cnt == pg_cnt else "РАСХОЖДЕНИЕ!"
        print(f"  {table}: pg={pg_cnt}, sqlite={sqlite_cnt} — {status}")

if __name__ == "__main__":
    main()
