"""Atomic CSV bootstrap, independent financial controls, and source fingerprints."""

from __future__ import annotations

import csv
import hashlib
import json
from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from psycopg import sql
from psycopg.pq import TransactionStatus

from p2p_source.db import PROJECT_ROOT, read_contract


def digest_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def init_schema(conn) -> dict:
    scripts = sorted((PROJECT_ROOT / "source_database/ddl").glob("*.sql"))
    scripts += sorted((PROJECT_ROOT / "source_database/indexes").glob("*.sql"))
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended('p2p-bootstrap',0))")
        existing = conn.execute("SELECT count(*) FROM pg_tables WHERE schemaname='p2p'").fetchone()[
            0
        ]
        if existing:
            raise ValueError(
                "p2p already contains tables. Use a fresh database; no data was reset."
            )
        for path in scripts:
            conn.execute(path.read_text(encoding="utf-8"))
    return {
        "schema": "p2p",
        "business_tables": len(read_contract()["tables"]),
        "scripts": [str(p.relative_to(PROJECT_ROOT)) for p in scripts],
    }


def verify_dataset(dataset: Path) -> dict:
    dataset = dataset.resolve()
    manifest = json.loads((dataset / "manifest.json").read_text(encoding="utf-8"))
    contract = read_contract()["tables"]
    if set(manifest["tables"]) != set(contract):
        raise ValueError("Dataset must contain exactly the 16 approved source tables.")
    for table, entry in manifest["tables"].items():
        if entry["file"] != f"{table}.csv":
            raise ValueError(f"CSV filename must be canonical: {table}.csv")
        path = (dataset / entry["file"]).resolve()
        if path.parent != dataset or not path.is_file():
            raise ValueError(f"Unsafe or missing dataset file for {table}.")
        if digest_file(path) != entry["sha256"]:
            raise ValueError(f"Dataset SHA256 mismatch: {table}")
        expected_columns = [item["name"] for item in contract[table]["columns"]]
        if entry.get("columns") != expected_columns:
            raise ValueError(f"Manifest column contract mismatch: {table}")
        with path.open(newline="", encoding="utf-8") as stream:
            rows = csv.reader(stream)
            if next(rows, None) != expected_columns:
                raise ValueError(f"CSV column contract mismatch: {table}")
            count = sum(1 for _ in rows)
        if count != entry["rows"]:
            raise ValueError(f"CSV count mismatch: {table}")
    return manifest


def _copy(conn, table: str, path: Path, columns: list[str], *, temporary=False) -> None:
    target = sql.Identifier(table) if temporary else sql.Identifier("p2p", table)
    statement = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER MATCH)").format(
        target, sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    with conn.cursor() as cursor:
        with cursor.copy(statement) as stream:
            with path.open("rb") as source:
                for block in iter(lambda: source.read(1024 * 1024), b""):
                    stream.write(block)


def _rows(dataset: Path, table: str):
    with (dataset / f"{table}.csv").open(newline="", encoding="utf-8") as stream:
        yield from csv.DictReader(stream)


def csv_controls(dataset: Path) -> dict:
    """Compute expectations from input CSVs, independent of generator's financial manifest."""
    totals = defaultdict(lambda: defaultdict(Decimal))
    currencies = ("INR", "USD", "EUR")
    for currency in currencies:
        for metric in (
            "ordered_net",
            "posted_invoice_net",
            "posted_invoice_gross",
            "settled_cash",
            "posted_allocations",
        ):
            totals[currency][metric] = Decimal(0)
    po_scope = {}
    for row in _rows(dataset, "purchase_order_headers"):
        po_scope[row["purchase_order_id"]] = (row["currency_code"], row["status"])
    for row in _rows(dataset, "purchase_order_lines"):
        currency, status = po_scope[row["purchase_order_id"]]
        if status in {"APPROVED", "OPEN", "CLOSED"} and row["status"] != "CANCELLED":
            totals[currency]["ordered_net"] += Decimal(row["line_net_amount"])
    for row in _rows(dataset, "invoice_headers"):
        if row["status"] == "POSTED":
            sign = int(row["direction"])
            totals[row["currency_code"]]["posted_invoice_net"] += sign * Decimal(row["net_amount"])
            totals[row["currency_code"]]["posted_invoice_gross"] += sign * Decimal(
                row["gross_amount"]
            )
    payment_scope = {}
    for row in _rows(dataset, "payment_headers"):
        payment_scope[row["payment_id"]] = row["currency_code"]
        if row["status"] == "SETTLED":
            totals[row["currency_code"]]["settled_cash"] += int(row["direction"]) * Decimal(
                row["payment_amount"]
            )
    for row in _rows(dataset, "invoice_payment_allocations"):
        if row["status"] == "POSTED":
            totals[payment_scope[row["payment_id"]]]["posted_allocations"] += int(
                row["direction"]
            ) * Decimal(row["allocated_amount"])
    return _format_totals(totals)


def _format_totals(totals) -> dict:
    result = {}
    for currency in sorted(totals):
        metrics = dict(totals[currency])
        metrics["outstanding"] = metrics["posted_invoice_gross"] - metrics["posted_allocations"]
        metrics["unapplied_cash"] = metrics["settled_cash"] - metrics["posted_allocations"]
        result[currency] = {key: f"{Decimal(value):.2f}" for key, value in sorted(metrics.items())}
    return result


def database_controls(conn) -> dict:
    totals = {
        currency: {
            metric: Decimal(0)
            for metric in (
                "ordered_net",
                "posted_invoice_net",
                "posted_invoice_gross",
                "settled_cash",
                "posted_allocations",
            )
        }
        for currency in ("INR", "USD", "EUR")
    }
    queries = [
        (
            """SELECT h.currency_code, SUM(l.line_net_amount)
             FROM p2p.purchase_order_headers h JOIN p2p.purchase_order_lines l USING(purchase_order_id)
             WHERE h.status IN ('APPROVED','OPEN','CLOSED') AND l.status <> 'CANCELLED'
             GROUP BY h.currency_code""",
            ("ordered_net",),
        ),
        (
            """SELECT currency_code, SUM(direction*net_amount), SUM(direction*gross_amount)
             FROM p2p.invoice_headers WHERE status='POSTED' GROUP BY currency_code""",
            ("posted_invoice_net", "posted_invoice_gross"),
        ),
        (
            """SELECT currency_code, SUM(direction*payment_amount)
             FROM p2p.payment_headers WHERE status='SETTLED' GROUP BY currency_code""",
            ("settled_cash",),
        ),
        (
            """SELECT p.currency_code, SUM(a.direction*a.allocated_amount)
             FROM p2p.invoice_payment_allocations a JOIN p2p.payment_headers p USING(payment_id)
             WHERE a.status='POSTED' GROUP BY p.currency_code""",
            ("posted_allocations",),
        ),
    ]
    for statement, names in queries:
        for row in conn.execute(statement).fetchall():
            for key, value in zip(names, row[1:], strict=True):
                totals[row[0]][key] = value
    return _format_totals(totals)


def source_fingerprints(conn) -> dict:
    """Hash all source columns in PK order using PostgreSQL's UTC JSON serialization."""
    result = {}
    for table, contract in read_contract()["tables"].items():
        digest = hashlib.sha256()
        count = 0
        statement = sql.SQL("SELECT row_to_json(t)::text FROM {} t ORDER BY {}").format(
            sql.Identifier("p2p", table), sql.Identifier(contract["primary_key"])
        )
        with conn.cursor(name=f"fingerprint_{table}") as cursor:
            cursor.execute(statement)
            for (row,) in cursor:
                digest.update(row.encode("utf-8") + b"\n")
                count += 1
        result[table] = {"rows": count, "sha256": digest.hexdigest()}
    return result


def _validation_report(conn, dataset: Path | None = None) -> dict:
    from p2p_source.commands import SourceCommands

    report = {
        "executed_at_utc": datetime.now(UTC).isoformat(),
        "database_version": conn.execute("SHOW server_version").fetchone()[0],
    }
    SourceCommands(conn).validate_all()
    report["source_fingerprints"] = source_fingerprints(conn)
    report["source_rows"] = sum(v["rows"] for v in report["source_fingerprints"].values())
    report["financial_controls"] = database_controls(conn)
    if dataset is not None:
        manifest = verify_dataset(dataset)
        expected_counts = {name: entry["rows"] for name, entry in manifest["tables"].items()}
        actual_counts = {
            name: entry["rows"] for name, entry in report["source_fingerprints"].items()
        }
        if expected_counts != actual_counts:
            raise ValueError(
                "Database counts differ from initial dataset; use validation without --dataset after incremental changes."
            )
        expected = csv_controls(dataset)
        if expected != report["financial_controls"]:
            raise ValueError("Independent CSV financial controls differ from PostgreSQL controls.")
        report["input_csv_reconciliation"] = "passed"
    report["validation"] = "passed"
    return report


def validate_database(conn, dataset: Path | None = None) -> dict:
    if conn.info.transaction_status == TransactionStatus.INTRANS:
        # A bootstrap caller already owns the transaction and all its source locks.
        return _validation_report(conn, dataset)
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        return _validation_report(conn, dataset)


def load_dataset(conn, dataset: Path) -> dict:
    """Bootstrap an EMPTY p2p schema atomically. Never disable constraints or truncate."""
    from p2p_source.commands import SOURCE_WRITE_LOCK, SourceCommands

    dataset = dataset.resolve()
    manifest = verify_dataset(dataset)
    contract = read_contract()["tables"]
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended('p2p-bootstrap',0))")
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (SOURCE_WRITE_LOCK,))
        for table in contract:
            if conn.execute(
                sql.SQL("SELECT EXISTS(SELECT 1 FROM {})").format(sql.Identifier("p2p", table))
            ).fetchone()[0]:
                raise ValueError(f"Refusing to overwrite nonempty source table: {table}")
        for table, info in contract.items():
            columns = [column["name"] for column in info["columns"]]
            path = dataset / manifest["tables"][table]["file"]
            if table == "invoice_headers":
                conn.execute(
                    "CREATE TEMP TABLE seed_invoice_headers (LIKE p2p.invoice_headers INCLUDING DEFAULTS) ON COMMIT DROP"
                )
                _copy(conn, "seed_invoice_headers", path, columns, temporary=True)
                expressions = []
                for column in columns:
                    if column == "status":
                        expressions.append(
                            sql.SQL("CASE WHEN status='POSTED' THEN 'DRAFT' ELSE status END")
                        )
                    elif column == "posted_at":
                        expressions.append(
                            sql.SQL("CASE WHEN status='POSTED' THEN NULL ELSE posted_at END")
                        )
                    else:
                        expressions.append(sql.Identifier(column))
                conn.execute(
                    sql.SQL(
                        "INSERT INTO p2p.invoice_headers ({}) SELECT {} FROM seed_invoice_headers ORDER BY invoice_id"
                    ).format(
                        sql.SQL(",").join(map(sql.Identifier, columns)),
                        sql.SQL(",").join(expressions),
                    )
                )
            else:
                _copy(conn, table, path, columns)
            if table == "invoice_lines":
                conn.execute("""UPDATE p2p.invoice_headers i SET status=s.status, posted_at=s.posted_at
                                FROM seed_invoice_headers s WHERE i.invoice_id=s.invoice_id AND s.status='POSTED'""")
        SourceCommands(conn).validate_all()
        expected = csv_controls(dataset)
        actual = database_controls(conn)
        if actual != expected:
            raise ValueError("Financial control mismatch: entire initial load rolled back.")
        for table in contract:
            conn.execute(sql.SQL("ANALYZE {}").format(sql.Identifier("p2p", table)))
        # All fallible source checks and the final report are completed BEFORE commit.
        report = validate_database(conn, dataset)
        # PostgreSQL sequence changes can survive rollback; business rows remain atomic.
        # Reseed only after every content validation has succeeded, never reuse source IDs.
        for table, info in contract.items():
            maximum = conn.execute(
                sql.SQL("SELECT coalesce(max({}),0) FROM {}").format(
                    sql.Identifier(info["primary_key"]), sql.Identifier("p2p", table)
                )
            ).fetchone()[0]
            sequence = conn.execute(
                "SELECT pg_get_serial_sequence(%s,%s)", ("p2p." + table, info["primary_key"])
            ).fetchone()[0]
            conn.execute("SELECT setval(%s,%s,%s)", (sequence, max(maximum, 1), maximum > 0))
    return report
