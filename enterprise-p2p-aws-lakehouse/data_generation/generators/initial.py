"""Build a reproducible CSV dataset without provisioning or contacting AWS."""

from __future__ import annotations

import json
import logging
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

import faker

from .configuration import normalize_config
from .context import Context
from .controls import build_controls, validate_source_shape
from .finance import generate_invoices, generate_payments
from .masters import generate_masters
from .procurement import generate_receipts, generate_requisitions_and_orders
from .storage import Store, sha256_file

LOGGER = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONTRACT_PATH = PROJECT_ROOT / "source_database" / "ddl" / "schema_contract.json"


def generate_dataset(
    config: dict[str, Any] | str | Path | None, output_dir: str | Path
) -> dict[str, Any]:
    """Generate exact configured rows and return the published manifest.

    Business rows are spooled to SQLite on disk and exported in primary-key
    order. Memory holds master lookup IDs, small document groups and scenario
    ID evidence; it does not hold all generated transaction dictionaries.
    An existing final dataset is never silently overwritten.
    """
    normalized = normalize_config(config)
    output = Path(output_dir).resolve()
    output.mkdir(parents=True, exist_ok=True)
    if any(
        (output / name).exists()
        for name in ["manifest.json", *(f"{table}.csv" for table in normalized["counts"])]
    ):
        raise FileExistsError("Output already contains a dataset; choose a new directory")
    contract = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
    if set(contract["tables"]) != set(normalized["counts"]):
        raise ValueError("Schema contract and requested source tables differ")
    with tempfile.TemporaryDirectory(prefix=".generation-", dir=output) as temporary:
        stage = Path(temporary)
        store = Store(stage / "spool.sqlite", contract)
        ctx = Context(normalized, store)
        try:
            for name, function in (
                ("masters", generate_masters),
                ("requisitions and purchase orders", generate_requisitions_and_orders),
                ("receipts", generate_receipts),
                ("invoices", generate_invoices),
                ("payments and allocations", generate_payments),
            ):
                LOGGER.info("Generating %s", name)
                function(ctx)
                store.connection.commit()
            validate_source_shape(ctx)
            controls = build_controls(ctx)
            tables = {table: store.export(table, stage) for table in contract["tables"]}
        finally:
            store.close()
        manifest = {
            "manifest_version": 1,
            "generator_version": "1.0.0",
            "synthetic_data": True,
            "config": normalized,
            "seed": normalized["seed"],
            "as_of_date": normalized["as_of_date"],
            "schema_contract_version": contract["contract_version"],
            "schema_contract_sha256": sha256_file(CONTRACT_PATH),
            "runtime": {
                "python": f"{sys.version_info.major}.{sys.version_info.minor}",
                "faker": faker.VERSION,
            },
            "csv": {
                "encoding": "utf-8",
                "delimiter": ",",
                "null": "",
                "header": True,
                "line_ending": "LF",
                "timestamp_timezone": "UTC",
            },
            "tables": tables,
            "total_rows": sum(table["rows"] for table in tables.values()),
            "expected_controls": controls,
            "scenarios": ctx.scenarios,
            "limitations": [
                "Synthetic Oracle-ERP-inspired business model; not official Oracle schemas or a real ERP connection.",
                "Each invoice/reversal has exactly two lines; custom counts must retain this ratio.",
                "Scenario IDs and master lookup IDs grow with the dataset; transaction rows use a disk-backed spool.",
                "Tax fractions are synthetic test parameters, not jurisdictional tax rules.",
                "CSV timestamps describe the synthetic cut; PostgreSQL posting/update commands record actual mutation timestamps.",
                "Configured scenario fractions are targets; overlapping scenarios, duplicates and reversals affect measured final coverage.",
            ],
        }
        (stage / "manifest.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        for table in tables.values():
            os.replace(stage / table["file"], output / table["file"])
        os.replace(stage / "manifest.json", output / "manifest.json")
    LOGGER.info("Generated %d rows across %d tables", manifest["total_rows"], len(tables))
    return manifest
