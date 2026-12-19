#!/usr/bin/env python3
"""Plan, inspect and atomically apply synthetic PostgreSQL CDC changes."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from p2p_source.commands import canonical_json  # noqa: E402
from p2p_source.db import connect, resolve_dsn  # noqa: E402
from p2p_source.incremental import (  # noqa: E402
    apply_incremental_batch,
    build_incremental_plan,
    prepare_delete_plan,
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="mode", required=True)
    prepare = subparsers.add_parser(
        "prepare-delete", help="Commit one designated draft DELETE fixture"
    )
    plan = subparsers.add_parser("plan", help="Read-only deterministic dry-run plan")
    apply = subparsers.add_parser(
        "apply", help="Apply one reviewed plan atomically; repeat is a no-op"
    )
    for command in (prepare, plan, apply):
        command.add_argument("--dsn-env", default="P2P_DSN")
        command.add_argument("--dsn-file")
        command.add_argument("--result", type=Path, help="Write result JSON without credentials")
    for command in (prepare, plan):
        command.add_argument("--batch-id", required=True)
        command.add_argument("--at", required=True, help="Explicit timezone-aware timestamp")
    plan.add_argument("--operations", type=int, default=100)
    plan.add_argument("--seed", type=int, default=43)
    plan.add_argument("--delete-fixture-id", type=int, required=True)
    plan.add_argument("--mix", help="JSON file with positive scenario weights")
    plan.add_argument("--output", type=Path, required=True)
    apply.add_argument("--plan", type=Path, required=True)
    args = parser.parse_args()
    with connect(resolve_dsn(args.dsn_env, args.dsn_file)) as conn:
        if args.mode == "prepare-delete":
            result = apply_incremental_batch(
                conn, prepare_delete_plan(batch_id=args.batch_id, at=args.at)
            )
        elif args.mode == "plan":
            weights = json.loads(Path(args.mix).read_text()) if args.mix else None
            # Repeatable-read gives all plan candidates and hashes one database snapshot.
            with conn.transaction():
                conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                result = build_incremental_plan(
                    conn,
                    batch_id=args.batch_id,
                    operations=args.operations,
                    seed=args.seed,
                    at=args.at,
                    delete_fixture_id=args.delete_fixture_id,
                    mix=weights,
                )
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
            result = {
                "plan_file": str(args.output),
                "planned_operations": result["planned_operations"],
                "command_count": len(result["commands"]),
                "scenario_command_counts": result["scenario_command_counts"],
                "read_only": True,
            }
        else:
            result = apply_incremental_batch(
                conn, json.loads(args.plan.read_text(encoding="utf-8"))
            )
    if args.result:
        args.result.parent.mkdir(parents=True, exist_ok=True)
        args.result.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(canonical_json(result))


if __name__ == "__main__":
    main()
