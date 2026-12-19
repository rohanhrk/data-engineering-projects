"""SQLite is a temporary disk spool, never the simulated source database."""

from __future__ import annotations

import csv
import hashlib
import sqlite3
from collections.abc import Iterable
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any


def scalar(value: Any) -> Any:
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Nonfinite decimal")
        return format(value, "f")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError("Naive datetime is not permitted")
        return value.isoformat(timespec="seconds")
    if isinstance(value, date):
        return value.isoformat()
    return value


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


class Store:
    def __init__(self, path: Path, contract: dict[str, Any]):
        self.connection = sqlite3.connect(path)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA journal_mode=OFF")
        self.connection.execute("PRAGMA synchronous=OFF")
        self.connection.execute("PRAGMA cache_size=-8192")
        self.contract = contract
        self.columns = {}
        self.insert_sql = {}
        for table, definition in contract["tables"].items():
            columns = [column["name"] for column in definition["columns"]]
            self.columns[table] = columns
            ddl = []
            for column in definition["columns"]:
                name = column["name"]
                kind = "INTEGER" if column["type"] in ("BIGINT", "INTEGER", "SMALLINT") else "TEXT"
                suffix = " PRIMARY KEY" if name == definition["primary_key"] else ""
                ddl.append(f'"{name}" {kind}{suffix}')
            self.connection.execute(f'CREATE TABLE "{table}" ({", ".join(ddl)})')
            self.insert_sql[table] = (
                f'INSERT INTO "{table}" VALUES ({", ".join("?" for _ in columns)})'
            )
            for column in definition["foreign_keys"]:
                self.connection.execute(
                    f'CREATE INDEX "ix_{table}_{column}" ON "{table}" ("{column}")'
                )

    def add(self, table: str, row: dict[str, Any]) -> None:
        expected = set(self.columns[table])
        if set(row) != expected:
            raise ValueError(f"{table} columns differ: {set(row) ^ expected}")
        for definition in self.contract["tables"][table]["columns"]:
            if row[definition["name"]] is None and not definition["nullable"]:
                raise ValueError(f"Required {table}.{definition['name']} is null")
        self.connection.execute(
            self.insert_sql[table], [scalar(row[col]) for col in self.columns[table]]
        )

    def query(self, sql: str, parameters: Iterable[Any] = ()) -> sqlite3.Cursor:
        return self.connection.execute(sql, tuple(parameters))

    def get(self, table: str, identifier: int) -> dict[str, Any]:
        pk = self.contract["tables"][table]["primary_key"]
        row = self.query(f'SELECT * FROM "{table}" WHERE "{pk}"=?', (identifier,)).fetchone()
        if row is None:
            raise ValueError(f"Missing generated {table} key {identifier}")
        return dict(row)

    def export(self, table: str, directory: Path) -> dict[str, Any]:
        path = directory / f"{table}.csv"
        pk = self.contract["tables"][table]["primary_key"]
        count = 0
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(self.columns[table])
            for row in self.query(f'SELECT * FROM "{table}" ORDER BY "{pk}"'):
                writer.writerow(["" if cell is None else cell for cell in row])
                count += 1
        return {
            "file": path.name,
            "rows": count,
            "sha256": sha256_file(path),
            "columns": self.columns[table],
        }

    def close(self) -> None:
        self.connection.close()
