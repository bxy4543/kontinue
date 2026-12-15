"""Runs inside the memory template. Only the fixed client selects the data split."""

import json
import re
import sqlite3
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

# Match the entire statement before handing it to SQLite. No arbitrary expressions,
# joins, literals as results, or references to tables outside this tool.
QUERY = re.compile(
    r"SELECT\s+(?:MIN|MAX|AVG)\s*\(\s*ms\s*\)\s+FROM\s+(?:now|idle)"
    r"\s+WHERE\s+wave\s*=\s*[0-9]{1,2}\s*;?",
    re.IGNORECASE | re.ASCII,
)


def database(tables: dict[str, dict[str, list[float]]]) -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    for table in ("now", "idle"):
        db.execute(f"CREATE TABLE {table}(wave INTEGER, ms REAL)")
        db.executemany(
            f"INSERT INTO {table} VALUES (?, ?)",
            [(int(wave), ms) for wave, row in tables[table].items() for ms in row],
        )
    db.commit()
    db.execute("PRAGMA query_only = ON")
    return db


def query(db: sqlite3.Connection, sql: str) -> str:
    sql = " ".join(sql.split())
    if not QUERY.fullmatch(sql):
        return "invalid"
    value = db.execute(sql).fetchone()[0]
    return "empty" if value is None else f"{value:.3f}"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        self.send_response(200 if self.path == "/ready" else 404)
        self.end_headers()

    def do_POST(self) -> None:
        size = int(self.headers["Content-Length"])
        if self.path not in stores or size > 4096:
            self.send_error(400)
            return
        sql = self.rfile.read(size).decode("utf-8")
        body = query(stores[self.path], sql).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    stores = {path: database(rows) for path, rows in json.loads(sys.argv[1]).items()}
    HTTPServer(("127.0.0.1", 8000), Handler).serve_forever()
