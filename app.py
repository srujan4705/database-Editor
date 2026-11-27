import os
import json

import psycopg
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import dict_row
from pydantic import BaseModel

HERE = os.path.dirname(os.path.abspath(__file__))

# Active connection lives in memory only; optional auto-connect from env.
STATE = {"conninfo": os.environ.get("DATABASE_URL")}

app = FastAPI()


def connect():
    if not STATE["conninfo"]:
        raise HTTPException(401, {"error": "Not connected"})
    return psycopg.connect(STATE["conninfo"], row_factory=dict_row, connect_timeout=10)


def describe(conninfo):
    d = conninfo_to_dict(conninfo)
    return f"{d.get('user', '')}@{d.get('host', 'localhost')}:{d.get('port', '5432')}/{d.get('dbname', '')}"


def list_tables(conn, schema):
    rows = conn.execute(
        """SELECT c.relname FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
           ORDER BY 1""",
        (schema,),
    ).fetchall()
    return [r["relname"] for r in rows]


def table_meta(conn, schema, table):
    # Whitelist: only tables that exist in the schema are reachable.
    if table not in list_tables(conn, schema):
        raise HTTPException(404, {"error": f"Unknown table: {schema}.{table}"})
    reg = (schema, table)
    columns = conn.execute(
        """SELECT a.attname AS name,
                  format_type(a.atttypid, a.atttypmod) AS type,
                  NOT a.attnotnull AS nullable,
                  pg_get_expr(d.adbin, d.adrelid) AS default,
                  (a.attgenerated <> '' OR a.attidentity = 'a') AS readonly
           FROM pg_attribute a
           LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
           WHERE a.attrelid = (quote_ident(%s) || '.' || quote_ident(%s))::regclass
             AND a.attnum > 0 AND NOT a.attisdropped
           ORDER BY a.attnum""",
        reg,
    ).fetchall()
    pk = conn.execute(
        """SELECT a.attname FROM pg_index i
           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
           WHERE i.indrelid = (quote_ident(%s) || '.' || quote_ident(%s))::regclass
             AND i.indisprimary
           ORDER BY array_position(i.indkey::int2[], a.attnum)""",
        reg,
    ).fetchall()
    return {"columns": columns, "pk": [r["attname"] for r in pk]}


@app.get("/")
def index():
    return FileResponse(os.path.join(HERE, "index.html"))


class ConnectRequest(BaseModel):
    url: str = ""
    host: str = ""
    port: int = 5432
    dbname: str = ""
    user: str = ""
    password: str = ""
    sslmode: str = "prefer"


@app.post("/api/connect")
def connect_db(req: ConnectRequest):
    if req.url:
        conninfo = req.url
    else:
        params = {"host": req.host, "port": str(req.port), "dbname": req.dbname,
                  "user": req.user, "password": req.password, "sslmode": req.sslmode}
        conninfo = make_conninfo(**{k: v for k, v in params.items() if v})
    try:
        with psycopg.connect(conninfo, connect_timeout=10):
            pass
    except psycopg.Error as e:
        raise HTTPException(400, {"error": str(e).strip()})
    STATE["conninfo"] = conninfo
    return {"label": describe(conninfo)}


@app.get("/api/connection")
def connection():
    c = STATE["conninfo"]
    return {"connected": bool(c), "label": describe(c) if c else None}


@app.post("/api/disconnect")
def disconnect():
    STATE["conninfo"] = None
    return {"connected": False}


@app.get("/api/schemas")
def schemas():
    with connect() as conn:
        return conn.execute(
            r"""SELECT n.nspname AS name, count(*) AS tables
                FROM pg_namespace n JOIN pg_class c ON c.relnamespace = n.oid
                WHERE c.relkind IN ('r', 'p')
                  AND n.nspname <> 'information_schema' AND n.nspname NOT LIKE 'pg\_%'
                GROUP BY 1 ORDER BY 1"""
        ).fetchall()


@app.get("/api/tables")
def tables(schema: str = "public"):
    with connect() as conn:
        return list_tables(conn, schema)


@app.get("/api/tables/{table}/meta")
def meta(table: str, schema: str = "public"):
    with connect() as conn:
        return table_meta(conn, schema, table)


@app.get("/api/tables/{table}/rows")
def rows(table: str, schema: str = "public", limit: int = 200, offset: int = 0, filters: str = "{}"):
    with connect() as conn:
        m = table_meta(conn, schema, table)
        t = sql.Identifier(schema, table)
        # filters = JSON {column: text}. Each is a case-insensitive "contains" match
        # over the WHOLE table; paging is applied after filtering.
        try:
            f = {k: v for k, v in json.loads(filters).items() if v not in (None, "")}
        except (ValueError, AttributeError):
            raise HTTPException(400, {"error": "filters must be a JSON object"})
        bad = set(f) - {c["name"] for c in m["columns"]}
        if bad:
            raise HTTPException(400, {"error": f"Invalid columns: {sorted(bad)}"})
        where, fparams = sql.SQL(""), []
        if f:
            where = sql.SQL(" WHERE ") + sql.SQL(" AND ").join(
                sql.SQL("{}::text ILIKE %s").format(sql.Identifier(k)) for k in f
            )
            # Escape LIKE wildcards so the search text is matched literally.
            fparams = ["%" + str(v).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
                       for v in f.values()]
        # Everything except booleans comes back as text: no precision loss on
        # numeric/bigint, and the text round-trips cleanly through ::type casts.
        cols = sql.SQL(", ").join(
            sql.Identifier(c["name"]) if c["type"] == "boolean"
            else sql.SQL("{}::text AS {}").format(sql.Identifier(c["name"]), sql.Identifier(c["name"]))
            for c in m["columns"]
        )
        order = (
            sql.SQL(" ORDER BY {}").format(sql.SQL(", ").join(map(sql.Identifier, m["pk"])))
            if m["pk"] else sql.SQL("")
        )
        data = conn.execute(
            sql.SQL("SELECT {} FROM {}{}{} LIMIT %s OFFSET %s").format(cols, t, where, order),
            fparams + [limit, offset],
        ).fetchall()
        total = conn.execute(sql.SQL("SELECT count(*) AS n FROM {}{}").format(t, where), fparams).fetchone()["n"]
    return {"rows": data, "total": total}


class SaveRequest(BaseModel):
    inserts: list[dict] = []  # [{col: value}]
    updates: list[dict] = []  # [{"pk": {...}, "values": {...}}]
    deletes: list[dict] = []  # [{"pk": {...}}]
    dry_run: bool = False


@app.post("/api/tables/{table}/save")
def save(table: str, req: SaveRequest, schema: str = "public"):
    with connect() as conn:
        m = table_meta(conn, schema, table)
        types = {c["name"]: c["type"] for c in m["columns"]}
        writable = {c["name"] for c in m["columns"] if not c["readonly"]}
        t = sql.Identifier(schema, table)

        def norm(v):
            return None if v == "" else v

        def val(col):  # %s cast to the column's real type, e.g. %s::numeric(10,2)
            return sql.SQL("%s::{}").format(sql.SQL(types[col]))

        def check(cols, allowed):
            bad = set(cols) - allowed
            if bad:
                raise HTTPException(400, {"error": f"Invalid columns: {sorted(bad)}"})

        def where(pk):
            if not m["pk"] or set(pk) != set(m["pk"]):
                raise HTTPException(400, {"error": "Full primary key required for update/delete"})
            cond = sql.SQL(" AND ").join(sql.SQL("{} = ").format(sql.Identifier(k)) + val(k) for k in pk)
            return cond, list(pk.values())

        stmts = []  # (kind, query, params)
        for d in req.deletes:
            w, p = where(d["pk"])
            stmts.append(("delete", sql.SQL("DELETE FROM {} WHERE ").format(t) + w, p))
        for u in req.updates:
            check(u["values"], writable)
            if not u["values"]:
                continue
            w, p = where(u["pk"])
            sets = sql.SQL(", ").join(sql.SQL("{} = ").format(sql.Identifier(c)) + val(c) for c in u["values"])
            stmts.append((
                "update",
                sql.SQL("UPDATE {} SET ").format(t) + sets + sql.SQL(" WHERE ") + w,
                [norm(v) for v in u["values"].values()] + p,
            ))
        for row in req.inserts:
            check(row, writable)
            if row:
                q = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                    t,
                    sql.SQL(", ").join(map(sql.Identifier, row)),
                    sql.SQL(", ").join(val(c) for c in row),
                )
                stmts.append(("insert", q, [norm(v) for v in row.values()]))
            else:
                stmts.append(("insert", sql.SQL("INSERT INTO {} DEFAULT VALUES").format(t), []))

        # ClientCursor binds values client-side, so mogrify() shows exactly what runs.
        cur = psycopg.ClientCursor(conn)
        executed = []
        for i, (kind, q, params) in enumerate(stmts):
            text = cur.mogrify(q, params)
            try:
                cur.execute(q, params)
            except psycopg.Error as e:
                # Raising inside `with connect()` rolls the whole transaction back.
                raise HTTPException(400, {"error": str(e).strip(), "sql": text, "index": i})
            if kind != "insert" and cur.rowcount != 1:
                raise HTTPException(409, {
                    "error": f"Expected 1 row, matched {cur.rowcount} (row changed or deleted by someone else?)",
                    "sql": text, "index": i,
                })
            executed.append(text)

        if req.dry_run:
            conn.rollback()

    return {
        "sql": executed,
        "committed": not req.dry_run,
        "counts": {"inserted": len(req.inserts), "updated": len(req.updates), "deleted": len(req.deletes)},
    }
