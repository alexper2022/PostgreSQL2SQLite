#!/usr/bin/env python3
import json
import sqlite3
from datetime import date, datetime, time, timedelta
from decimal import Decimal

from psycopg2.extras import Range
import psycopg2

PG = dict(host="localhost",         # <-- host          - IP или имя хоста сервера PostgreSQL
          port=5432,                # <-- port          - порт сервера PostgreSQL
          dbname="dbname",          # <-- dbname        - имя базы данных PostgreSQL
          user="user",              # <-- user          - имя пользователя PostgreSQL
          password="password")      # <-- password      - пароль пользователя PostgreSQL
SCHEMA = "SCHEMA"                   # <-- SCHEMA        - имя схемы, где лежат таблицы в базе данных PostgreSQL
SQLITE_PATH = "SQLITE.db"           # <-- SQLITE_PATH   - имя файла базы SQLite куда копируются данные
BATCH = 2000

TYPE_MAP = {
    "smallint": "INTEGER", "integer": "INTEGER", "bigint": "INTEGER",
    "boolean": "INTEGER",
    "real": "REAL", "double precision": "REAL",
    "numeric": "REAL", "decimal": "REAL", "money": "REAL",
    "uuid": "TEXT", "json": "TEXT", "jsonb": "TEXT", "xml": "TEXT",
    "bytea": "BLOB",
}

FK_ACTIONS = {"a": "NO ACTION", "r": "RESTRICT", "c": "CASCADE",
              "n": "SET NULL", "d": "SET DEFAULT"}

def pg_type_to_sqlite(t):
    t = t.lower()
    if t in TYPE_MAP:
        return TYPE_MAP[t]
    if t.endswith("[]"):
        return "TEXT"
    return "TEXT"

def convert(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Range):
        return str(value)
    if isinstance(value, timedelta):
        total = int(value.total_seconds())
        d, rem = divmod(total, 86400)
        h, rem = divmod(rem, 3600)
        m, s = divmod(rem, 60)
        return f"{d} day {h:02d}:{m:02d}:{s:02d}" if d else f"{h:02d}:{m:02d}:{s:02d}"
    if isinstance(value, memoryview):
        return bytes(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return str(value)

def get_tables(cur):
    cur.execute("""
        SELECT c.relname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s
          AND c.relkind IN ('r', 'p')   -- обычные таблицы + секционированные родители
          AND NOT c.relispartition      -- сами секции не создаём
        ORDER BY c.relname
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

def get_fks(cur, table):
    """Читает внешние ключи таблицы из pg_constraint."""
    cur.execute("""
        SELECT con.conname, src_a.attname, tgt_cls.relname, tgt_a.attname,
               con.confdeltype, con.confupdtype
        FROM pg_constraint con
        JOIN pg_class src_cls ON src_cls.oid = con.conrelid
        JOIN pg_namespace nsp ON nsp.oid = src_cls.relnamespace
        JOIN pg_class tgt_cls ON tgt_cls.oid = con.confrelid
        JOIN unnest(con.conkey) WITH ORDINALITY AS src_k(attnum, ord) ON true
        JOIN unnest(con.confkey) WITH ORDINALITY AS tgt_k(attnum, ord)
             ON src_k.ord = tgt_k.ord
        JOIN pg_attribute src_a
          ON src_a.attrelid = con.conrelid AND src_a.attnum = src_k.attnum
        JOIN pg_attribute tgt_a
          ON tgt_a.attrelid = con.confrelid AND tgt_a.attnum = tgt_k.attnum
        WHERE con.contype = 'f' AND nsp.nspname = %s AND src_cls.relname = %s
        ORDER BY con.conname, src_k.ord
    """, (SCHEMA, table))
    fks = {}
    for name, src_col, tgt_table, tgt_col, deltype, updtype in cur.fetchall():
        fk = fks.setdefault(name, {"src": [], "tgt": [], "tgt_table": tgt_table,
                                   "del": deltype, "upd": updtype})
        fk["src"].append(src_col)
        fk["tgt"].append(tgt_col)
    return list(fks.values())

def create_table(sq, table, columns, pk, fks):
    cols = []
    for name, dtype, nullable in columns:
        part = f'"{name}" {pg_type_to_sqlite(dtype)}'
        if nullable == "NO" and name not in pk:
            part += " NOT NULL"
        cols.append(part)
    if pk:
        cols.append("PRIMARY KEY (" + ", ".join(f'"{c}"' for c in pk) + ")")
    for fk in fks:
        src = ", ".join(f'"{c}"' for c in fk["src"])
        tgt = ", ".join(f'"{c}"' for c in fk["tgt"])
        cols.append(
            f'FOREIGN KEY ({src}) REFERENCES "{fk["tgt_table"]}" ({tgt}) '
            f'ON DELETE {FK_ACTIONS.get(fk["del"], "NO ACTION")} '
            f'ON UPDATE {FK_ACTIONS.get(fk["upd"], "NO ACTION")}'
        )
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

def create_fk_indexes(sq, tables, fks_by_table):
    """Индексы по колонкам внешних ключей — иначе проверки и JOIN будут тормозить."""
    for table in tables:
        for fk in fks_by_table[table]:
            cols = ", ".join(f'"{c}"' for c in fk["src"])
            idx = f'idx_{table}_' + "_".join(fk["src"])
            try:
                sq.execute(f'CREATE INDEX "{idx}" ON "{table}" ({cols})')
                print(f"  индекс {idx}: создан")
            except sqlite3.OperationalError:
                pass  # индекс с таким именем уже есть

def main():
    pg = psycopg2.connect(**PG)
    pg.set_session(readonly=True)
    sq = sqlite3.connect(SQLITE_PATH)
    sq.execute("PRAGMA foreign_keys = OFF")
    pg_cur = pg.cursor()

    tables = get_tables(pg_cur)
    fks_by_table = {t: get_fks(pg_cur, t) for t in tables}
    print(f"Найдено таблиц: {len(tables)}\n")
    for t in tables:
        print(f"  {t}: внешних ключей {len(fks_by_table[t])}")

    for table in tables:
        columns = get_columns(pg_cur, table)
        pk = get_pk(pg_cur, table)
        create_table(sq, table, columns, pk, fks_by_table[table])
        sq.commit()
        n = copy_table(pg_cur, sq, table, columns)
        sq.commit()
        print(f"{table}: перенесено {n} строк")

    print("\nИндексы:")
    create_fk_indexes(sq, tables, fks_by_table)
    sq.commit()

    print("\nПроверка:")
    sq_cur = sq.cursor()
    for table in tables:
        sqlite_cnt = sq_cur.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
        pg_cur.execute(f'SELECT COUNT(*) FROM "{SCHEMA}"."{table}"')
        pg_cnt = pg_cur.fetchone()[0]
        status = "OK" if sqlite_cnt == pg_cnt else "РАСХОЖДЕНИЕ!"
        print(f"  {table}: pg={pg_cnt}, sqlite={sqlite_cnt} — {status}")

    sq.execute("PRAGMA foreign_keys = ON")
    violations = sq_cur.execute("PRAGMA foreign_key_check").fetchall()
    if violations:
        print(f"\nВНИМАНИЕ: нарушенных ссылок {len(violations)}, первые 10: {violations[:10]}")
    else:
        print("\nforeign_key_check: нарушенных внешних ключей нет — связи консистентны")

if __name__ == "__main__":
    main()
