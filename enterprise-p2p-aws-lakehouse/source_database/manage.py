"""Phase2 schema/bootstrap/validation CLI. Run from the repository root."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import psycopg

from p2p_source.db import connect, resolve_dsn
from p2p_source.loading import init_schema, load_dataset, validate_database, verify_dataset


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["init-schema", "verify-files", "load", "validate"])
    parser.add_argument("--dataset", type=Path)
    parser.add_argument("--dsn-env", default="P2P_DSN")
    parser.add_argument("--dsn-file", type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    if args.action in {"load", "verify-files"} and args.dataset is None:
        parser.error("--dataset is required for load and verify-files")
    if args.action == "verify-files":
        manifest = verify_dataset(args.dataset)
        report = {
            "validation": "passed",
            "input_rows": sum(v["rows"] for v in manifest["tables"].values()),
            "tables": len(manifest["tables"]),
        }
    else:
        with connect(resolve_dsn(args.dsn_env, args.dsn_file)) as conn:
            if args.action == "init-schema":
                report = init_schema(conn)
            elif args.action == "load":
                report = load_dataset(conn, args.dataset)
            else:
                report = validate_database(conn, args.dataset)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, psycopg.Error) as exc:
        raise SystemExit(f"Phase2 action failed: {exc}") from None
