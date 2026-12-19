"""Boundary and failure tests for verified, atomic source bootstrap.

Integration tests create and remove their own uniquely named databases. They never
reset the database named in a connection file or touch an existing source schema.
"""

from __future__ import annotations

import csv
import json
import os
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from p2p_source import loading
from p2p_source.db import connect, read_contract

STAMP = "2026-01-01T00:00:00+00:00"


def _write_dataset(directory: Path, records: dict | None = None) -> Path:
    directory.mkdir(parents=True)
    manifest = {"tables": {}}
    for table, info in read_contract()["tables"].items():
        columns = [column["name"] for column in info["columns"]]
        rows = (records or {}).get(table, [])
        path = directory / f"{table}.csv"
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=columns)
            writer.writeheader()
            for source in rows:
                row = {column: None for column in columns}
                row.update(created_at=STAMP, updated_at=STAMP)
                row.update(source)
                writer.writerow(row)
        manifest["tables"][table] = {
            "file": path.name,
            "columns": columns,
            "rows": len(rows),
            "sha256": loading.digest_file(path),
        }
    (directory / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return directory


def _manifest(dataset: Path) -> dict:
    return json.loads((dataset / "manifest.json").read_text(encoding="utf-8"))


def _save_manifest(dataset: Path, manifest: dict) -> None:
    (dataset / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")


def _financial_records() -> dict:
    """One payment funds two invoices: gross 110, paid 75, allocated 55 INR."""
    return {
        "business_units": [
            {
                "business_unit_id": 41,
                "business_unit_code": "LOAD_BU",
                "business_unit_name": 'Unit, with a newline\nand "quotes"',
                "country_code": "IN",
                "functional_currency_code": "INR",
                "business_timezone": "Asia/Kolkata",
                "status": "ACTIVE",
            }
        ],
        "departments": [
            {
                "department_id": 51,
                "business_unit_id": 41,
                "department_code": "LOAD_DEPT",
                "department_name": "Procurement",
                "status": "ACTIVE",
            }
        ],
        "employees": [
            {
                "employee_id": 61,
                "department_id": 51,
                "employee_number": "LOAD_EMP",
                "full_name": "Synthetic Loader",
                "work_email": "load@example.invalid",
                "job_role": "BUYER",
                "status": "ACTIVE",
            }
        ],
        "suppliers": [
            {
                "supplier_id": 71,
                "supplier_code": "LOAD_SUP",
                "legal_name": "Loader supplier",
                "country_code": "IN",
                "default_currency_code": "INR",
                "payment_terms_days": 30,
                "status": "ACTIVE",
            }
        ],
        "items": [
            {
                "item_id": 81,
                "item_code": "LOAD_ITEM",
                "item_name": "Loader item",
                "category_code": "PARTS",
                "unit_of_measure": "EA",
                "status": "ACTIVE",
            }
        ],
        "warehouses": [
            {
                "warehouse_id": 91,
                "business_unit_id": 41,
                "warehouse_code": "LOAD_WH",
                "warehouse_name": "Loader warehouse",
                "country_code": "IN",
                "status": "ACTIVE",
            }
        ],
        "requisition_headers": [
            {
                "requisition_id": 101,
                "business_unit_id": 41,
                "requisition_number": "LOAD_REQ",
                "requester_employee_id": 61,
                "requested_at": "2026-01-01T09:00:00Z",
                "currency_code": "INR",
                "approved_at": "2026-01-01T10:00:00Z",
                "approver_employee_id": 61,
                "status": "APPROVED",
            }
        ],
        "requisition_lines": [
            {
                "requisition_line_id": 111,
                "requisition_id": 101,
                "line_number": 1,
                "item_id": 81,
                "charge_department_id": 51,
                "requested_quantity": "10.0000",
                "estimated_unit_price": "10.000000",
                "required_by_date": "2026-01-15",
                "status": "SOURCED",
            }
        ],
        "purchase_order_headers": [
            {
                "purchase_order_id": 121,
                "business_unit_id": 41,
                "supplier_id": 71,
                "buyer_employee_id": 61,
                "po_number": "LOAD_PO",
                "currency_code": "INR",
                "ordered_at": "2026-01-02T09:00:00Z",
                "approved_at": "2026-01-02T10:00:00Z",
                "agreed_payment_terms_days": 30,
                "status": "OPEN",
            }
        ],
        "purchase_order_lines": [
            {
                "purchase_order_line_id": 131,
                "purchase_order_id": 121,
                "line_number": 1,
                "requisition_line_id": 111,
                "item_id": 81,
                "charge_department_id": 51,
                "warehouse_id": 91,
                "ordered_quantity": "10.0000",
                "unit_price": "10.000000",
                "line_discount_amount": "0.00",
                "line_net_amount": "100.00",
                "original_promised_date": "2026-01-15",
                "promised_delivery_date": "2026-01-15",
                "status": "OPEN",
            }
        ],
        "receipt_headers": [
            {
                "receipt_id": 141,
                "business_unit_id": 41,
                "supplier_id": 71,
                "warehouse_id": 91,
                "receipt_number": "LOAD_RECEIPT",
                "received_at": "2026-01-09T09:00:00Z",
                "status": "INSPECTED",
            }
        ],
        "receipt_lines": [
            {
                "receipt_line_id": 151,
                "receipt_id": 141,
                "purchase_order_line_id": 131,
                "line_number": 1,
                "received_quantity": "10.0000",
                "accepted_quantity": "10.0000",
                "rejected_quantity": "0.0000",
                "inspected_at": "2026-01-09T10:00:00Z",
            }
        ],
        "invoice_headers": [
            {
                "invoice_id": invoice_id,
                "business_unit_id": 41,
                "supplier_id": 71,
                "supplier_invoice_number": f"LOAD_INV_{invoice_id}",
                "invoice_date": "2026-01-10",
                "due_date": "2026-02-09",
                "currency_code": "INR",
                "agreed_payment_terms_days": 30,
                "document_type": "INVOICE",
                "direction": 1,
                "net_amount": "50.00",
                "tax_amount": "5.00",
                "freight_amount": "0.00",
                "gross_amount": "55.00",
                "posted_at": "2026-01-10T12:00:00Z",
                "status": "POSTED",
            }
            for invoice_id in (161, 162)
        ],
        "invoice_lines": [
            {
                "invoice_line_id": line_id,
                "invoice_id": invoice_id,
                "line_number": 1,
                "purchase_order_line_id": 131,
                "item_id": 81,
                "invoiced_quantity": "5.0000",
                "unit_price": "10.000000",
                "line_discount_amount": "0.00",
                "net_amount": "50.00",
                "tax_amount": "5.00",
                "allocated_freight_amount": "0.00",
                "gross_amount": "55.00",
            }
            for line_id, invoice_id in ((171, 161), (172, 162))
        ],
        "payment_headers": [
            {
                "payment_id": 181,
                "business_unit_id": 41,
                "supplier_id": 71,
                "payment_reference": "LOAD_PAYMENT",
                "payment_date": "2026-01-12",
                "currency_code": "INR",
                "payment_method": "BANK_TRANSFER",
                "payment_type": "DISBURSEMENT",
                "direction": 1,
                "payment_amount": "75.00",
                "settled_at": "2026-01-12T12:00:00Z",
                "status": "SETTLED",
            }
        ],
        "invoice_payment_allocations": [
            {
                "allocation_id": allocation_id,
                "payment_id": 181,
                "invoice_id": invoice_id,
                "allocation_reference": f"LOAD_ALLOC_{allocation_id}",
                "allocated_at": "2026-01-12T13:00:00Z",
                "allocated_amount": amount,
                "direction": 1,
                "status": "POSTED",
            }
            for allocation_id, invoice_id, amount in ((191, 161, "30.00"), (192, 162, "25.00"))
        ],
    }


@pytest.fixture
def financial_dataset(tmp_path):
    return _write_dataset(tmp_path / "dataset", _financial_records())


@pytest.fixture
def isolated_connection():
    """Use explicit test configuration; create only our own disposable database."""
    dsn = os.environ.get("P2P_TEST_DSN")
    if not dsn:
        filename = os.environ.get("P2P_DSN_FILE")
        if not filename:
            pytest.skip("Set P2P_TEST_DSN or run with_local_postgres.py for integration tests")
        dsn = json.loads(Path(filename).read_text(encoding="utf-8"))["dsn"]
    name = f"p2p_loading_test_{uuid4().hex[:16]}"
    with psycopg.connect(make_conninfo(dsn, dbname="postgres"), autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with connect(make_conninfo(dsn, dbname=name)) as connection:
                yield connection
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


def test_verify_accepts_valid_csv_with_quoted_newline(financial_dataset):
    manifest = loading.verify_dataset(financial_dataset)
    assert len(manifest["tables"]) == 16
    assert sum(entry["rows"] for entry in manifest["tables"].values()) == 19


def test_verify_rejects_changed_file_bytes(financial_dataset):
    with (financial_dataset / "suppliers.csv").open("a", encoding="utf-8") as stream:
        stream.write("\n")
    with pytest.raises(ValueError, match="SHA256 mismatch"):
        loading.verify_dataset(financial_dataset)


def test_verify_rejects_noncanonical_filename(financial_dataset):
    original = financial_dataset / "suppliers.csv"
    original.rename(financial_dataset / "supplier_alias.csv")
    manifest = _manifest(financial_dataset)
    manifest["tables"]["suppliers"]["file"] = "supplier_alias.csv"
    _save_manifest(financial_dataset, manifest)
    with pytest.raises(ValueError, match="canonical"):
        loading.verify_dataset(financial_dataset)


def test_verify_rejects_symlink_escape(financial_dataset, tmp_path):
    original = financial_dataset / "suppliers.csv"
    outside = tmp_path / "outside_suppliers.csv"
    original.rename(outside)
    try:
        original.symlink_to(outside)
    except OSError:
        pytest.skip("This platform does not permit creating symlinks")
    with pytest.raises(ValueError, match="Unsafe or missing"):
        loading.verify_dataset(financial_dataset)


@pytest.mark.parametrize("fault", ["columns", "count", "table_set"])
def test_verify_rejects_manifest_contract_changes(financial_dataset, fault):
    manifest = _manifest(financial_dataset)
    if fault == "columns":
        manifest["tables"]["suppliers"]["columns"] = ["supplier_id"]
    elif fault == "count":
        manifest["tables"]["suppliers"]["rows"] = 2
    else:
        manifest["tables"].pop("suppliers")
    _save_manifest(financial_dataset, manifest)
    with pytest.raises(ValueError):
        loading.verify_dataset(financial_dataset)


def test_independent_csv_controls_do_not_double_count_payment(financial_dataset):
    actual = loading.csv_controls(financial_dataset)
    assert actual["INR"] == {
        "ordered_net": "100.00",
        "posted_invoice_net": "100.00",
        "posted_invoice_gross": "110.00",
        "settled_cash": "75.00",
        "posted_allocations": "55.00",
        "outstanding": "55.00",
        "unapplied_cash": "20.00",
    }
    assert all(value == "0.00" for value in actual["USD"].values())
    assert all(value == "0.00" for value in actual["EUR"].values())


@pytest.mark.integration
def test_schema_initialization_rolls_back_on_later_script_failure(
    isolated_connection, tmp_path, monkeypatch
):
    ddl = tmp_path / "source_database/ddl"
    ddl.mkdir(parents=True)
    (ddl / "001_probe.sql").write_text(
        "CREATE SCHEMA p2p; CREATE TABLE p2p.bootstrap_probe (id bigint PRIMARY KEY);",
        encoding="utf-8",
    )
    (ddl / "002_fail.sql").write_text("SELECT definitely_missing_p2p_function();", encoding="utf-8")
    monkeypatch.setattr(loading, "PROJECT_ROOT", tmp_path)
    with pytest.raises(psycopg.errors.UndefinedFunction):
        loading.init_schema(isolated_connection)
    assert isolated_connection.execute("SELECT to_regnamespace('p2p')").fetchone()[0] is None


@pytest.mark.integration
def test_copy_staged_posting_controls_reseed_and_no_overwrite(
    isolated_connection, financial_dataset
):
    loading.init_schema(isolated_connection)
    report = loading.load_dataset(isolated_connection, financial_dataset)
    assert report["source_rows"] == 19
    assert report["input_csv_reconciliation"] == "passed"
    assert report["financial_controls"] == loading.csv_controls(financial_dataset)
    assert (
        isolated_connection.execute(
            "SELECT business_unit_name FROM p2p.business_units WHERE business_unit_id=41"
        ).fetchone()[0]
        == 'Unit, with a newline\nand "quotes"'
    )
    assert isolated_connection.execute(
        "SELECT contact_email,bank_account_token FROM p2p.suppliers WHERE supplier_id=71"
    ).fetchone() == (None, None)
    invoices = isolated_connection.execute(
        "SELECT status,posted_at,created_at,updated_at FROM p2p.invoice_headers ORDER BY invoice_id"
    ).fetchall()
    assert all(status == "POSTED" for status, *_ in invoices)
    assert all(posted.isoformat() == "2026-01-10T12:00:00+00:00" for _, posted, *_ in invoices)
    assert all(
        created == datetime.fromisoformat(STAMP) and updated > created
        for _, _, created, updated in invoices
    )
    with pytest.raises(ValueError, match="Refusing to overwrite"):
        loading.load_dataset(isolated_connection, financial_dataset)
    with pytest.raises(ValueError, match="already contains tables"):
        loading.init_schema(isolated_connection)
    assert (
        loading.validate_database(isolated_connection)["source_fingerprints"]
        == report["source_fingerprints"]
    )
    # Explicit seed ID 71 must not collide with a subsequent identity insert.
    inserted = isolated_connection.execute(
        """INSERT INTO p2p.suppliers
           (supplier_code,legal_name,country_code,default_currency_code,payment_terms_days,status)
           VALUES ('NEXT_SUP','Next supplier','IN','INR',30,'ACTIVE') RETURNING supplier_id"""
    ).fetchone()[0]
    assert inserted == 72


@pytest.mark.integration
def test_final_report_failure_rolls_back_loaded_rows(
    isolated_connection, financial_dataset, monkeypatch
):
    loading.init_schema(isolated_connection)

    def failing_fingerprints(_connection):
        raise ValueError("Injected final fingerprint failure")

    monkeypatch.setattr(loading, "source_fingerprints", failing_fingerprints)
    with pytest.raises(ValueError, match="Injected final fingerprint failure"):
        loading.load_dataset(isolated_connection, financial_dataset)
    assert isolated_connection.execute("SELECT count(*) FROM p2p.business_units").fetchone()[0] == 0
    assert isolated_connection.execute("SELECT count(*) FROM p2p.invoice_lines").fetchone()[0] == 0


@pytest.mark.integration
def test_late_copy_constraint_failure_rolls_back_parent_rows(isolated_connection, tmp_path):
    records = _financial_records()
    records["invoice_lines"][1]["unit_price"] = "11.000000"  # Deliberate equation mismatch.
    dataset = _write_dataset(tmp_path / "bad_dataset", records)
    loading.verify_dataset(
        dataset
    )  # Hash/shape verification is separate from row/business validity.
    loading.init_schema(isolated_connection)
    with pytest.raises(psycopg.errors.CheckViolation):
        loading.load_dataset(isolated_connection, dataset)
    for table in read_contract()["tables"]:
        count = isolated_connection.execute(
            sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("p2p", table))
        ).fetchone()[0]
        assert count == 0, table
