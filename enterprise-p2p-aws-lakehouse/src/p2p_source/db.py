"""Small shared database boundary; never print credentials or silently reset data."""

from __future__ import annotations

import json
import os
from pathlib import Path

import psycopg

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONTRACT_PATH = PROJECT_ROOT / "source_database" / "ddl" / "schema_contract.json"


def read_contract() -> dict:
    return json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))


def resolve_dsn(dsn_env: str = "P2P_DSN", dsn_file: str | Path | None = None) -> str:
    """Read an environment DSN or a private local connection file, without logging it."""
    if os.environ.get(dsn_env):
        return os.environ[dsn_env]
    path = Path(dsn_file or os.environ.get("P2P_DSN_FILE", ".local/postgres/connection.json"))
    if not path.is_file():
        raise ValueError(
            f"Set {dsn_env} or P2P_DSN_FILE, pass --dsn-file, or start the local PostgreSQL first."
        )
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data.get("dsn"), str) or not data["dsn"]:
        raise ValueError("Connection file must contain a nonempty 'dsn' string.")
    return data["dsn"]


def connect(dsn: str | None = None) -> psycopg.Connection:
    """Use explicit transaction blocks; UTC session semantics on every connection."""
    conn = psycopg.connect(dsn or resolve_dsn(), autocommit=True)
    conn.execute("SET TIME ZONE 'UTC'")
    return conn
