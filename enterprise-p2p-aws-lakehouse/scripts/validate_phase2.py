"""Validate a complete baseline and100/1000-change batches in a NEW local test DB.

The connected source database is never reset. This script creates and drops only its
own uniquely named test database. Run through with_local_postgres.py when needed.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from p2p_source.commands import content_hash
from p2p_source.db import PROJECT_ROOT, connect, resolve_dsn
from p2p_source.incremental import (
    apply_incremental_batch,
    build_incremental_plan,
    prepare_delete_plan,
)
from p2p_source.loading import init_schema, load_dataset, source_fingerprints, validate_database


def write_json(directory: Path, name: str, value: dict) -> None:
    (directory / name).write_text(
        json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--report-dir", type=Path, default=Path("artifacts/phase2"))
    parser.add_argument("--dsn-file", type=Path)
    parser.add_argument("--at", default="2026-11-02T12:00:00+00:00")
    args = parser.parse_args()
    dsn = resolve_dsn(dsn_file=args.dsn_file)
    if conninfo_to_dict(dsn).get("host") not in {"127.0.0.1", "localhost", "::1"}:
        raise ValueError("This Phase2 test harness only accepts a local PostgreSQL server.")
    args.report_dir.mkdir(parents=True, exist_ok=True)
    test_database = "p2p_validation_" + uuid4().hex[:12]
    started = time.perf_counter()
    with psycopg.connect(make_conninfo(dsn, dbname="postgres"), autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(test_database)))
        try:
            with connect(make_conninfo(dsn, dbname=test_database)) as conn:
                schema = init_schema(conn)
                sql_tests = (PROJECT_ROOT / "tests/sql/001_source_guards.sql").read_text()
                conn.execute(sql_tests)
                sql_negative_cases = sql_tests.count("SELECT pg_temp.expect_sqlstate(")
                assert conn.execute("SELECT count(*) FROM p2p.invoice_headers").fetchone()[0] == 0
                baseline = load_dataset(conn, args.dataset)
                write_json(args.report_dir, "initial_load_report.json", baseline)
                expected_rows = baseline["source_rows"]
                cases = []
                for operations in (100, 1000):
                    fixture = apply_incremental_batch(
                        conn, prepare_delete_plan(batch_id=f"fixture-{operations}", at=args.at)
                    )
                    fixture_result = fixture["command_results"][0]["result"]
                    leaf = fixture_result["requisition_line_id"]
                    expected_rows += fixture["operation_counts"].get("I", 0)
                    with conn.transaction():
                        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                        before = source_fingerprints(conn)
                        plan = build_incremental_plan(
                            conn,
                            batch_id=f"incremental-{operations}",
                            operations=operations,
                            seed=43,
                            at=args.at,
                            delete_fixture_id=leaf,
                        )
                        second_plan = build_incremental_plan(
                            conn,
                            batch_id=f"incremental-{operations}",
                            operations=operations,
                            seed=43,
                            at=args.at,
                            delete_fixture_id=leaf,
                        )
                        assert content_hash(plan) == content_hash(second_plan), (
                            "Plan is not deterministic"
                        )
                        assert before == source_fingerprints(conn), "Planning mutated source rows"
                    write_json(args.report_dir, f"plan_{operations}.json", plan)
                    applied = apply_incremental_batch(conn, plan)
                    assert applied["actual_operations"] == operations
                    assert set(applied["operation_counts"]) == {"I", "U", "D"}
                    expected_rows += (
                        applied["operation_counts"]["I"] - applied["operation_counts"]["D"]
                    )
                    with conn.transaction():
                        after = source_fingerprints(conn)
                    replay = apply_incremental_batch(conn, plan)
                    assert replay["replayed"] is True
                    with conn.transaction():
                        assert after == source_fingerprints(conn), "Replay changed source content"
                    ledger_count = conn.execute(
                        "SELECT count(*) FROM p2p_control.event_ledger WHERE batch_id=%s",
                        (plan["batch_id"],),
                    ).fetchone()[0]
                    assert ledger_count == operations, "Replay duplicated event ledger entries"
                    validation = validate_database(conn)
                    assert validation["source_rows"] == expected_rows
                    write_json(args.report_dir, f"applied_{operations}.json", applied)
                    write_json(args.report_dir, f"validation_after_{operations}.json", validation)
                    cases.append(
                        {
                            "operations": operations,
                            "operation_counts": applied["operation_counts"],
                            "plan_deterministic": True,
                            "plan_read_only": True,
                            "replay_no_source_change": True,
                            "ledger_rows": ledger_count,
                            "source_rows_after": validation["source_rows"],
                            "validation": "passed",
                        }
                    )
                summary = {
                    "status": "passed",
                    "scope": "local PostgreSQL source; AWS DMS not exercised",
                    "database_version": baseline["database_version"],
                    "business_tables": schema["business_tables"],
                    "sql_negative_cases_passed": sql_negative_cases,
                    "baseline_rows": baseline["source_rows"],
                    "input_csv_reconciliation": "passed",
                    "initial_financial_controls": baseline["financial_controls"],
                    "incremental_cases": cases,
                    "elapsed_seconds": round(time.perf_counter() - started, 3),
                }
                write_json(args.report_dir, "phase2_end_to_end.json", summary)
                print(json.dumps(summary, indent=2, sort_keys=True))
        finally:
            # This identifier was created by this invocation; no preexisting DB is touched.
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(test_database)))


if __name__ == "__main__":
    main()
