"""Independent CSV-level financial and relationship invariants for initial data."""

from __future__ import annotations

import csv
import hashlib
import json
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from data_generation.generators import generate_dataset
from data_generation.generators.configuration import DEFAULT_COUNTS, normalize_config

ROOT = Path(__file__).resolve().parents[1]
SMALL = ROOT / "data_generation" / "config" / "small.json"
CONTRACT = ROOT / "source_database" / "ddl" / "schema_contract.json"


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    path = tmp_path_factory.mktemp("initial")
    manifest = generate_dataset(SMALL, path)
    tables = {}
    for table, metadata in manifest["tables"].items():
        with (path / metadata["file"]).open(newline="", encoding="utf-8") as handle:
            tables[table] = list(csv.DictReader(handle))
    return path, manifest, tables


def keyed(rows, key):
    return {int(row[key]): row for row in rows}


def test_default_contract_volume_is_exact():
    assert len(DEFAULT_COUNTS) == 16
    assert sum(DEFAULT_COUNTS.values()) == 86_872
    assert normalize_config(None)["as_of_date"] == "2026-11-01"


def test_csv_headers_hashes_counts_and_foreign_keys(generated):
    path, manifest, tables = generated
    contract = json.loads(CONTRACT.read_text())
    assert set(tables) == set(contract["tables"])
    for table, rows in tables.items():
        metadata = manifest["tables"][table]
        assert len(rows) == metadata["rows"] == manifest["config"]["counts"][table]
        assert (
            hashlib.sha256((path / metadata["file"]).read_bytes()).hexdigest() == metadata["sha256"]
        )
        assert metadata["columns"] == [
            column["name"] for column in contract["tables"][table]["columns"]
        ]
        for fk, reference in contract["tables"][table]["foreign_keys"].items():
            target_table, target_key = reference.split(".")
            targets = {row[target_key] for row in tables[target_table]}
            assert all(not row[fk] or row[fk] in targets for row in rows)


def test_rerun_is_byte_identical_and_seed_changes_output(generated, tmp_path):
    path, manifest, _ = generated
    second = tmp_path / "same"
    generate_dataset(SMALL, second)
    for filename in [
        "manifest.json",
        *(metadata["file"] for metadata in manifest["tables"].values()),
    ]:
        assert (path / filename).read_bytes() == (second / filename).read_bytes()
    config = json.loads(SMALL.read_text())
    config["seed"] += 1
    changed = generate_dataset(config, tmp_path / "changed")
    assert (
        changed["tables"]["invoice_headers"]["sha256"]
        != manifest["tables"]["invoice_headers"]["sha256"]
    )


def test_no_silent_overwrite_and_invalid_volumes_fail(generated, tmp_path):
    path, _, _ = generated
    with pytest.raises(FileExistsError):
        generate_dataset(SMALL, path)
    config = json.loads(SMALL.read_text())
    config["counts"]["invoice_lines"] += 1
    with pytest.raises(ValueError, match="twice"):
        generate_dataset(config, tmp_path / "bad")
    with pytest.raises(ValueError, match="Unknown configuration"):
        normalize_config({"sead": 42})


def test_invoice_line_arithmetic_scope_and_full_reversal_identity(generated):
    _, manifest, tables = generated
    headers = keyed(tables["invoice_headers"], "invoice_id")
    po_lines = keyed(tables["purchase_order_lines"], "purchase_order_line_id")
    po_headers = keyed(tables["purchase_order_headers"], "purchase_order_id")
    lines = keyed(tables["invoice_lines"], "invoice_line_id")
    grouped = defaultdict(list)
    for line in lines.values():
        grouped[int(line["invoice_id"])].append(line)
        header = headers[int(line["invoice_id"])]
        po = po_headers[int(po_lines[int(line["purchase_order_line_id"])]["purchase_order_id"])]
        assert all(
            header[field] == po[field]
            for field in ("business_unit_id", "supplier_id", "currency_code")
        )
        assert line["item_id"] == po_lines[int(line["purchase_order_line_id"])]["item_id"]
        net = (
            Decimal(line["invoiced_quantity"]) * Decimal(line["unit_price"])
            - Decimal(line["line_discount_amount"])
        ).quantize(Decimal("0.01"), rounding="ROUND_HALF_UP")
        assert net == Decimal(line["net_amount"])
        assert sum(
            Decimal(line[field])
            for field in ("net_amount", "tax_amount", "allocated_freight_amount")
        ) == Decimal(line["gross_amount"])
    for identifier, header in headers.items():
        assert len(grouped[identifier]) == 2
        for header_name, line_name in (
            ("net_amount", "net_amount"),
            ("tax_amount", "tax_amount"),
            ("freight_amount", "allocated_freight_amount"),
            ("gross_amount", "gross_amount"),
        ):
            assert Decimal(header[header_name]) == sum(
                Decimal(line[line_name]) for line in grouped[identifier]
            )
    for fixture in manifest["scenarios"]["invoice_reversals"]:
        original = headers[fixture["original_invoice_id"]]
        reversal = headers[fixture["reversal_invoice_id"]]
        assert original["status"] == reversal["status"] == "POSTED"
        assert original["gross_amount"] == reversal["gross_amount"]
        assert reversal["direction"] == "-1"
        assert reversal["due_date"] == original["due_date"]
        for line in grouped[fixture["reversal_invoice_id"]]:
            source = lines[int(line["reverses_invoice_line_id"])]
            for field in (
                "purchase_order_line_id",
                "item_id",
                "invoiced_quantity",
                "unit_price",
                "line_discount_amount",
                "net_amount",
                "tax_amount",
                "allocated_freight_amount",
                "gross_amount",
            ):
                assert source[field] == line[field]


def test_allocations_respect_every_invoice_and_payment_root(generated):
    _, manifest, tables = generated
    invoices = keyed(tables["invoice_headers"], "invoice_id")
    payments = keyed(tables["payment_headers"], "payment_id")
    allocations = keyed(tables["invoice_payment_allocations"], "allocation_id")
    liability = defaultdict(Decimal)
    cash = defaultdict(Decimal)
    invoice_allocated = defaultdict(Decimal)
    payment_allocated = defaultdict(Decimal)
    for identifier, invoice in invoices.items():
        if invoice["status"] == "POSTED":
            liability[int(invoice["reverses_invoice_id"] or identifier)] += int(
                invoice["direction"]
            ) * Decimal(invoice["gross_amount"])
    for identifier, payment in payments.items():
        if payment["status"] == "SETTLED":
            cash[int(payment["reverses_payment_id"] or identifier)] += int(
                payment["direction"]
            ) * Decimal(payment["payment_amount"])
    for row in allocations.values():
        invoice = invoices[int(row["invoice_id"])]
        payment = payments[int(row["payment_id"])]
        assert invoice["status"] == "POSTED" and payment["status"] == "SETTLED"
        assert all(
            invoice[field] == payment[field]
            for field in ("business_unit_id", "supplier_id", "currency_code")
        )
        assert datetime.fromisoformat(row["allocated_at"]) >= max(
            datetime.fromisoformat(invoice["posted_at"]),
            datetime.fromisoformat(payment["settled_at"]),
        )
        amount = int(row["direction"]) * Decimal(row["allocated_amount"])
        invoice_allocated[int(invoice["reverses_invoice_id"] or invoice["invoice_id"])] += amount
        payment_allocated[int(payment["reverses_payment_id"] or payment["payment_id"])] += amount
        if row["direction"] == "-1":
            original = allocations[int(row["reverses_allocation_id"])]
            assert original["direction"] == "1"
            assert original["allocated_amount"] == row["allocated_amount"]
            assert original["invoice_id"] == row["invoice_id"]
            assert datetime.fromisoformat(row["allocated_at"]) >= datetime.fromisoformat(
                original["allocated_at"]
            )
    for identifier, amount in liability.items():
        assert Decimal(0) <= invoice_allocated[identifier] <= amount
    for identifier, amount in cash.items():
        assert Decimal(0) <= payment_allocated[identifier] <= amount
    for identifier in manifest["scenarios"]["partial_payment_invoice_ids"]:
        assert Decimal(0) < invoice_allocated[identifier] < liability[identifier]
    for identifier in manifest["scenarios"]["unapplied_cash_payment_ids"]:
        assert payment_allocated[identifier] < cash[identifier]
    assert manifest["scenarios"]["multi_invoice_payment_ids"]


def test_receipt_scenarios_and_inspection_chronology(generated):
    _, manifest, tables = generated
    po_lines = keyed(tables["purchase_order_lines"], "purchase_order_line_id")
    po_headers = keyed(tables["purchase_order_headers"], "purchase_order_id")
    headers = keyed(tables["receipt_headers"], "receipt_id")
    received, rejected, pending = defaultdict(Decimal), defaultdict(Decimal), defaultdict(Decimal)
    for row in tables["receipt_lines"]:
        identifier = int(row["purchase_order_line_id"])
        header = headers[int(row["receipt_id"])]
        po = po_headers[int(po_lines[identifier]["purchase_order_id"])]
        assert all(header[field] == po[field] for field in ("business_unit_id", "supplier_id"))
        assert header["warehouse_id"] == po_lines[identifier]["warehouse_id"]
        assert datetime.fromisoformat(header["received_at"]) >= datetime.fromisoformat(
            po["ordered_at"]
        )
        amount, accepted, bad = (
            Decimal(row[field])
            for field in ("received_quantity", "accepted_quantity", "rejected_quantity")
        )
        assert Decimal(0) <= accepted + bad <= amount
        if header["status"] == "INSPECTED":
            assert accepted + bad == amount
            assert row["inspected_at"]
        if row["inspected_at"]:
            assert datetime.fromisoformat(row["inspected_at"]) >= datetime.fromisoformat(
                header["received_at"]
            )
        if bad:
            assert row["rejection_reason"]
        received[identifier] += amount
        rejected[identifier] += bad
        pending[identifier] += amount - accepted - bad
    for identifier in manifest["scenarios"]["partial_receipt_po_line_ids"]:
        assert Decimal(0) < received[identifier] < Decimal(po_lines[identifier]["ordered_quantity"])
    for identifier in manifest["scenarios"]["rejected_receipt_po_line_ids"]:
        assert rejected[identifier] > 0
    for identifier in manifest["scenarios"]["pending_inspection_po_line_ids"]:
        assert pending[identifier] > 0


def test_duplicate_candidates_are_exact_and_late_dates_are_distinct(generated):
    _, manifest, tables = generated
    headers = keyed(tables["invoice_headers"], "invoice_id")
    groups = defaultdict(list)
    duplicate_fields = (
        "supplier_id",
        "supplier_invoice_number",
        "invoice_date",
        "currency_code",
        "gross_amount",
    )
    for identifier, row in headers.items():
        if row["document_type"] == "INVOICE":
            groups[tuple(row[field] for field in duplicate_fields)].append(identifier)
    observed = sorted(sorted(group) for group in groups.values() if len(group) > 1)
    assert observed == sorted(manifest["scenarios"]["duplicate_invoice_pairs"])
    for identifier in manifest["scenarios"]["late_business_date_invoice_ids"]:
        header = headers[identifier]
        assert (
            datetime.fromisoformat(header["created_at"]).date()
            - datetime.fromisoformat(header["invoice_date"]).date()
        ).days >= 14


def test_manifest_currency_controls_are_independently_reconciled(generated):
    _, manifest, tables = generated
    invoices = keyed(tables["invoice_headers"], "invoice_id")
    for currency, expected in manifest["expected_controls"]["by_currency"].items():
        liability = sum(
            (
                int(row["direction"]) * Decimal(row["gross_amount"])
                for row in invoices.values()
                if row["currency_code"] == currency and row["status"] == "POSTED"
            ),
            Decimal(0),
        )
        cash = sum(
            (
                int(row["direction"]) * Decimal(row["payment_amount"])
                for row in tables["payment_headers"]
                if row["currency_code"] == currency and row["status"] == "SETTLED"
            ),
            Decimal(0),
        )
        allocated = sum(
            (
                int(row["direction"]) * Decimal(row["allocated_amount"])
                for row in tables["invoice_payment_allocations"]
                if invoices[int(row["invoice_id"])]["currency_code"] == currency
                and row["status"] == "POSTED"
            ),
            Decimal(0),
        )
        assert liability == Decimal(expected["posted_invoice_gross_signed"])
        assert cash == Decimal(expected["settled_payment_amount_signed"])
        assert allocated == Decimal(expected["posted_allocation_amount_signed"])
        assert liability - allocated == Decimal(expected["outstanding_invoice_amount"])
        assert cash - allocated == Decimal(expected["unapplied_cash_amount"])
