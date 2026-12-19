"""Explicit volume and business-scenario configuration; no wall-clock defaults."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

DEFAULT_COUNTS = {
    "business_units": 8,
    "departments": 40,
    "employees": 500,
    "suppliers": 300,
    "items": 1500,
    "warehouses": 24,
    "requisition_headers": 6000,
    "requisition_lines": 14000,
    "purchase_order_headers": 5000,
    "purchase_order_lines": 12000,
    "receipt_headers": 6000,
    "receipt_lines": 12000,
    "invoice_headers": 6500,
    "invoice_lines": 13000,
    "payment_headers": 4500,
    "invoice_payment_allocations": 5500,
}

DEFAULT_SCENARIOS = {
    "duplicate_invoice_pairs": 32,
    "invoice_reversals": 16,
    "payment_reversals": 16,
    "allocation_deallocations": 16,
    "nonsettled_payments": 100,
    "split_allocation_invoices": 64,
    "late_invoice_documents": 24,
    "partial_receipt_fraction": "0.20",
    "rejected_receipt_fraction": "0.05",
    "pending_inspection_fraction": "0.05",
    "partial_payment_fraction": "0.20",
    "split_po_fraction": "0.10",
    "cancelled_po_fraction": "0.03",
    "draft_po_fraction": "0.05",
}


def normalize_config(config: dict[str, Any] | str | Path | None) -> dict[str, Any]:
    if config is None:
        supplied: dict[str, Any] = {}
    elif isinstance(config, (str, Path)):
        supplied = json.loads(Path(config).read_text(encoding="utf-8"))
    else:
        supplied = dict(config)
    unknown = set(supplied) - {
        "config_version",
        "seed",
        "as_of_date",
        "volume_scale",
        "counts",
        "scenarios",
    }
    if unknown:
        raise ValueError(f"Unknown configuration keys: {sorted(unknown)}")
    scale = supplied.get("volume_scale", 1)
    if not isinstance(scale, int) or isinstance(scale, bool) or scale < 1:
        raise ValueError("volume_scale must be a positive integer; use counts for small fixtures")
    counts = {key: value * scale for key, value in DEFAULT_COUNTS.items()}
    overrides = supplied.get("counts", {})
    if set(overrides) - set(counts):
        raise ValueError("counts contains unknown source tables")
    counts.update(overrides)
    if any(not isinstance(n, int) or isinstance(n, bool) or n < 1 for n in counts.values()):
        raise ValueError("Every table count must be a positive integer")
    scenarios = {
        key: value * scale if isinstance(value, int) else value
        for key, value in DEFAULT_SCENARIOS.items()
    }
    scenario_overrides = supplied.get("scenarios", {})
    if set(scenario_overrides) - set(scenarios):
        raise ValueError("scenarios contains unknown names")
    scenarios.update(scenario_overrides)
    for key, value in scenarios.items():
        if key.endswith("_fraction"):
            fraction = Decimal(str(value))
            if not fraction.is_finite() or not Decimal(0) <= fraction < Decimal(1):
                raise ValueError(f"{key} must be finite and in [0, 1)")
            scenarios[key] = str(fraction)
        elif not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError(f"{key} must be a nonnegative integer")
    as_of = supplied.get("as_of_date", "2026-11-01")
    date.fromisoformat(as_of)
    seed = supplied.get("seed", 42)
    if not isinstance(seed, int) or isinstance(seed, bool):
        raise ValueError("seed must be an integer")
    for table in ("departments", "employees", "warehouses"):
        if counts[table] < counts["business_units"]:
            raise ValueError(f"{table} must cover every business unit")
    if counts["employees"] < counts["departments"]:
        raise ValueError("employees must cover every department")
    for header, line in (
        ("requisition_headers", "requisition_lines"),
        ("purchase_order_headers", "purchase_order_lines"),
        ("receipt_headers", "receipt_lines"),
    ):
        if counts[line] < 2 * counts[header]:
            raise ValueError(f"This goods fixture requires at least two {line} per header")
    # Reversal documents mirror their original line set. Two lines per invoice
    # makes exact configurable volumes and the two-PO fixture unambiguous.
    if counts["invoice_lines"] != 2 * counts["invoice_headers"]:
        raise ValueError("invoice_lines must equal twice invoice_headers in this fixture")
    if counts["requisition_headers"] < counts["purchase_order_headers"]:
        raise ValueError("requisition_headers must be >= purchase_order_headers")
    reserved = 2 * scenarios["duplicate_invoice_pairs"] + scenarios["invoice_reversals"]
    if reserved >= counts["invoice_headers"] // 2:
        raise ValueError("Too many duplicate/reversal scenarios for the invoice count")
    if (
        scenarios["payment_reversals"] + scenarios["nonsettled_payments"]
        >= counts["payment_headers"]
    ):
        raise ValueError("Payment scenarios leave no original settled payments")
    if Decimal(scenarios["cancelled_po_fraction"]) + Decimal(
        scenarios["draft_po_fraction"]
    ) >= Decimal("0.5"):
        raise ValueError("At least half of POs must be eligible for downstream fixtures")
    return {
        "config_version": supplied.get("config_version", 1),
        "seed": seed,
        "as_of_date": as_of,
        "volume_scale": scale,
        "counts": counts,
        "scenarios": scenarios,
    }
