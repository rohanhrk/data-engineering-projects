"""Run the Phase2 acceptance gate with PostgreSQL integration tests enabled."""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

from p2p_source.db import resolve_dsn


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, default=Path("generated/initial"))
    parser.add_argument("--report-dir", type=Path, default=Path("artifacts/phase2"))
    args = parser.parse_args()
    if not (os.environ.get("P2P_DSN") or os.environ.get("P2P_DSN_FILE")):
        raise ValueError(
            "Set P2P_DSN_FILE or use scripts/with_local_postgres.py so integration tests run."
        )
    resolve_dsn()
    args.report_dir.mkdir(parents=True, exist_ok=True)
    xml_path = args.report_dir / "pytest_results.xml"
    commands = [
        [sys.executable, "-m", "ruff", "check", "."],
        [sys.executable, "-m", "ruff", "format", "--check", "."],
        [sys.executable, "-m", "pytest", "-q", f"--junitxml={xml_path}"],
        [
            sys.executable,
            "scripts/validate_phase2.py",
            "--dataset",
            str(args.dataset),
            "--report-dir",
            str(args.report_dir),
        ],
    ]
    for command in commands:
        subprocess.run(command, check=True)
    suites = ET.parse(xml_path).getroot()
    totals = {
        key: sum(int(suite.attrib.get(key, "0")) for suite in suites.iter("testsuite"))
        for key in ("tests", "failures", "errors", "skipped")
    }
    if any(totals[key] for key in ("failures", "errors", "skipped")):
        raise ValueError("Acceptance requires zero failed, errored, or skipped tests.")
    summary = {
        "status": "passed",
        "pytest": totals,
        "ruff_check": "passed",
        "ruff_format_check": "passed",
        "python": sys.version.split()[0],
        "packages": {
            name: importlib.metadata.version(name)
            for name in ("Faker", "psycopg", "pytest", "ruff")
        },
        "full_baseline_and_incremental_validation": "phase2_end_to_end.json",
        "aws_resources_created": False,
    }
    end_to_end = json.loads((args.report_dir / "phase2_end_to_end.json").read_text())
    summary["sql_negative_cases_passed"] = end_to_end["sql_negative_cases_passed"]
    (args.report_dir / "acceptance_summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
