"""Real PostgreSQL command, rollback, replay and financial concurrency tests."""

from __future__ import annotations

import copy
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from p2p_source.commands import (
    PRIMARY_KEYS,
    SourceCommands,
    SourceValidationError,
    content_hash,
    decimal_value,
    utc_time,
)
from p2p_source.db import resolve_dsn
from p2p_source.incremental import (
    BatchConflictError,
    apply_incremental_batch,
    build_incremental_plan,
    prepare_delete_plan,
)

ROOT = Path(__file__).resolve().parents[1]
AT = "2026-11-02T12:00:00+00:00"
BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(scope="module")
def command_test_dsn():
    """Own a fresh database; never reset the configured source database."""
    if not (os.environ.get("P2P_DSN") or os.environ.get("P2P_DSN_FILE")):
        pytest.skip("Use scripts/with_local_postgres.py to run real PostgreSQL integration tests")
    base_dsn = resolve_dsn()
    name = "p2p_command_tests_" + uuid4().hex[:12]
    with psycopg.connect(make_conninfo(base_dsn, dbname="postgres"), autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield make_conninfo(base_dsn, dbname=name)
    finally:
        with psycopg.connect(make_conninfo(base_dsn, dbname="postgres"), autocommit=True) as admin:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


def seed_commands_fixture(conn):
    for name in ("001_tables.sql", "002_row_guards.sql"):
        conn.execute((ROOT / "source_database" / "ddl" / name).read_text())
    conn.execute((ROOT / "source_database" / "indexes" / "001_indexes.sql").read_text())
    source = SourceCommands(conn, validate_on_change=False)

    def insert(table, **values):
        values.update(created_at=BASE_TIME, updated_at=BASE_TIME)
        return source._insert(table, values)

    insert(
        "business_units",
        business_unit_code="TEST",
        business_unit_name="Synthetic test BU",
        country_code="IN",
        functional_currency_code="INR",
        business_timezone="UTC",
        status="ACTIVE",
    )
    insert(
        "departments",
        business_unit_id=1,
        department_code="BUY",
        department_name="Buying",
        status="ACTIVE",
    )
    insert(
        "employees",
        department_id=1,
        employee_number="E1",
        full_name="Synthetic Person",
        work_email="test@example.invalid",
        job_role="BUYER",
        status="ACTIVE",
    )
    insert(
        "suppliers",
        supplier_code="S1",
        legal_name="Synthetic supplier",
        country_code="IN",
        default_currency_code="INR",
        payment_terms_days=30,
        status="ACTIVE",
    )
    insert(
        "items",
        item_code="I1",
        item_name="Synthetic item",
        category_code="TEST",
        unit_of_measure="EA",
        status="ACTIVE",
    )
    insert(
        "warehouses",
        business_unit_id=1,
        warehouse_code="W1",
        warehouse_name="Test warehouse",
        country_code="IN",
        status="ACTIVE",
    )
    insert(
        "requisition_headers",
        business_unit_id=1,
        requisition_number="R1",
        requester_employee_id=1,
        requested_at="2026-01-01T08:00:00Z",
        currency_code="INR",
        approved_at="2026-01-01T09:00:00Z",
        approver_employee_id=1,
        status="APPROVED",
    )
    insert(
        "requisition_lines",
        requisition_id=1,
        line_number=1,
        item_id=1,
        charge_department_id=1,
        requested_quantity=100,
        estimated_unit_price=10,
        required_by_date="2026-01-15",
        status="SOURCED",
    )
    insert(
        "purchase_order_headers",
        business_unit_id=1,
        supplier_id=1,
        buyer_employee_id=1,
        po_number="PO1",
        currency_code="INR",
        ordered_at="2026-01-02T09:00:00Z",
        approved_at="2026-01-02T10:00:00Z",
        agreed_payment_terms_days=30,
        status="OPEN",
    )
    insert(
        "purchase_order_lines",
        purchase_order_id=1,
        line_number=1,
        requisition_line_id=1,
        item_id=1,
        charge_department_id=1,
        warehouse_id=1,
        ordered_quantity=100,
        unit_price=10,
        line_discount_amount=0,
        line_net_amount=1000,
        original_promised_date="2026-01-15",
        promised_delivery_date="2026-01-15",
        status="OPEN",
    )
    insert(
        "receipt_headers",
        business_unit_id=1,
        supplier_id=1,
        warehouse_id=1,
        receipt_number="RC1",
        received_at="2026-01-10T10:00:00Z",
        status="INSPECTED",
    )
    insert(
        "receipt_lines",
        receipt_id=1,
        purchase_order_line_id=1,
        line_number=1,
        received_quantity=10,
        accepted_quantity=9,
        rejected_quantity=1,
        inspected_at="2026-01-10T11:00:00Z",
        rejection_reason="SYNTHETIC_DAMAGE",
    )
    for invoice_id, net, tax, freight, desired in (
        (1, 100, 10, 5, "POSTED"),
        (2, 50, 5, 0, "DRAFT"),
        (3, 100, 10, 0, "APPROVED"),
    ):
        insert(
            "invoice_headers",
            business_unit_id=1,
            supplier_id=1,
            supplier_invoice_number=f"INV{invoice_id}",
            invoice_date="2026-01-10",
            due_date="2026-02-09",
            currency_code="INR",
            agreed_payment_terms_days=30,
            document_type="INVOICE",
            direction=1,
            net_amount=net,
            tax_amount=tax,
            freight_amount=freight,
            gross_amount=net + tax + freight,
            status="DRAFT",
        )
        components = (
            [(6, 60, 6, 2), (4, 40, 4, 3)] if invoice_id == 1 else [(net / 10, net, tax, freight)]
        )
        for line_number, (quantity, line_net, line_tax, line_freight) in enumerate(
            components, start=1
        ):
            insert(
                "invoice_lines",
                invoice_id=invoice_id,
                line_number=line_number,
                purchase_order_line_id=1,
                item_id=1,
                invoiced_quantity=quantity,
                unit_price=10,
                line_discount_amount=0,
                net_amount=line_net,
                tax_amount=line_tax,
                allocated_freight_amount=line_freight,
                gross_amount=line_net + line_tax + line_freight,
            )
        if desired != "DRAFT":
            values = {"status": desired}
            if desired == "POSTED":
                values["posted_at"] = "2026-01-10T12:00:00Z"
            source._update("invoice_headers", invoice_id, values)
    insert(
        "payment_headers",
        business_unit_id=1,
        supplier_id=1,
        payment_reference="P1",
        payment_date="2026-01-12",
        currency_code="INR",
        payment_method="BANK_TRANSFER",
        payment_type="DISBURSEMENT",
        direction=1,
        payment_amount=300,
        settled_at="2026-01-12T10:00:00Z",
        status="SETTLED",
    )
    insert(
        "payment_headers",
        business_unit_id=1,
        supplier_id=1,
        payment_reference="P2",
        payment_date="2026-01-12",
        currency_code="INR",
        payment_method="BANK_TRANSFER",
        payment_type="DISBURSEMENT",
        direction=1,
        payment_amount=110,
        status="PENDING",
    )
    insert(
        "invoice_payment_allocations",
        payment_id=1,
        invoice_id=1,
        allocation_reference="A1",
        allocated_at="2026-01-13T10:00:00Z",
        allocated_amount=20,
        direction=1,
        status="POSTED",
    )
    source.validate_all()


@pytest.fixture
def command_db(command_test_dsn):
    with psycopg.connect(command_test_dsn, autocommit=True) as conn:
        conn.execute("SET TIME ZONE 'UTC'")
        with conn.transaction(force_rollback=True):
            seed_commands_fixture(conn)
            yield conn


def source_fingerprint(conn):
    source = SourceCommands(conn)
    return content_hash(
        {
            table: source._rows(
                sql.SQL("SELECT * FROM {} ORDER BY {}").format(
                    sql.Identifier("p2p", table), sql.Identifier(pk)
                )
            )
            for table, pk in PRIMARY_KEYS.items()
        }
    )


def plan_for(conn, name="batch-100", operations=100):
    prepared = apply_incremental_batch(conn, prepare_delete_plan(batch_id=name + "-fixture", at=AT))
    fixture_id = prepared["command_results"][0]["result"]["requisition_line_id"]
    return build_incremental_plan(
        conn, batch_id=name, operations=operations, seed=43, at=AT, delete_fixture_id=fixture_id
    )


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity", "1.001"])
def test_decimal_rejects_nonfinite_and_extra_precision(value):
    with pytest.raises(SourceValidationError):
        decimal_value(value)


def test_timestamp_requires_timezone():
    with pytest.raises(SourceValidationError):
        utc_time("2026-11-02T12:00:00")


@pytest.mark.integration
@pytest.mark.parametrize("operations", [100, 1000])
def test_exact_mutation_counts_and_idempotent_replay(command_db, operations):
    plan = plan_for(command_db, operations=operations)
    before = source_fingerprint(command_db)
    same = build_incremental_plan(
        command_db,
        batch_id=plan["batch_id"],
        operations=operations,
        seed=43,
        at=AT,
        delete_fixture_id=plan["commands"][0]["arguments"]["requisition_line_id"],
    )
    assert plan == same
    assert source_fingerprint(command_db) == before  # Planning is read-only.
    first = apply_incremental_batch(command_db, plan)
    after = source_fingerprint(command_db)
    replay = apply_incremental_batch(command_db, plan)
    assert first["actual_operations"] == sum(first["operation_counts"].values()) == operations
    assert set(first["operation_counts"]) == {"I", "U", "D"}
    assert first["operation_counts"]["D"] == 1
    assert replay["replayed"] and not first["replayed"]
    assert replay["command_results"] == first["command_results"]
    assert source_fingerprint(command_db) == after != before
    assert (
        command_db.execute(
            "SELECT count(*) FROM p2p_control.event_ledger WHERE batch_id=%s", (plan["batch_id"],)
        ).fetchone()[0]
        == operations
    )
    SourceCommands(command_db).validate_all()


@pytest.mark.integration
def test_same_batch_different_plan_is_rejected(command_db):
    plan = plan_for(command_db)
    apply_incremental_batch(command_db, plan)
    changed = copy.deepcopy(plan)
    changed["seed"] = 999
    with pytest.raises(BatchConflictError, match="different plan fingerprint"):
        apply_incremental_batch(command_db, changed)


@pytest.mark.integration
def test_stale_plan_does_not_overwrite_new_source_state(command_db):
    plan = plan_for(command_db)
    SourceCommands(command_db).update_supplier_terms(1, 60)
    before = source_fingerprint(command_db)
    with pytest.raises(BatchConflictError, match="stale"):
        apply_incremental_batch(command_db, plan)
    assert source_fingerprint(command_db) == before
    assert (
        command_db.execute(
            "SELECT count(*) FROM p2p_control.batch_ledger WHERE batch_id=%s", (plan["batch_id"],)
        ).fetchone()[0]
        == 0
    )


@pytest.mark.integration
def test_new_allocation_without_header_change_invalidates_plan(command_db):
    plan = plan_for(command_db)
    original = SourceCommands(command_db)._row("invoice_headers", 1, lock=False)
    SourceCommands(command_db).allocate_payment(1, 1, "1.00", "CONCURRENT-CHANGE", AT)
    assert SourceCommands(command_db)._row("invoice_headers", 1, lock=False) == original
    before = source_fingerprint(command_db)
    with pytest.raises(BatchConflictError, match="financial root membership"):
        apply_incremental_batch(command_db, plan)
    assert source_fingerprint(command_db) == before


@pytest.mark.integration
def test_long_batch_ids_do_not_collide_after_reference_truncation(command_db):
    prefix = "same-long-prefix-" * 4
    plans = [plan_for(command_db, prefix + suffix) for suffix in ("A", "B")]
    assert (
        plans[0]["commands"][1]["arguments"]["reference"]
        != plans[1]["commands"][1]["arguments"]["reference"]
    )
    assert (
        plans[0]["commands"][0]["arguments"]["requisition_line_id"]
        != plans[1]["commands"][0]["arguments"]["requisition_line_id"]
    )


@pytest.mark.integration
def test_failed_batch_rolls_back_rows_events_and_marker(command_db):
    plan = plan_for(command_db, "bad-batch")
    plan["commands"][1]["arguments"]["amount"] = "1000000.00"
    before = source_fingerprint(command_db)
    with pytest.raises(SourceValidationError, match="invoice_allocation_cap"):
        apply_incremental_batch(command_db, plan)
    assert source_fingerprint(command_db) == before
    assert (
        command_db.execute(
            "SELECT count(*) FROM p2p_control.batch_ledger WHERE batch_id='bad-batch'"
        ).fetchone()[0]
        == 0
    )
    assert (
        command_db.execute(
            "SELECT count(*) FROM p2p_control.event_ledger WHERE batch_id='bad-batch'"
        ).fetchone()[0]
        == 0
    )


@pytest.mark.integration
def test_invoice_reversal_mirrors_lines_and_offsets_allocations(command_db):
    source = SourceCommands(command_db)
    result = source.reverse_invoice(1, "INV-REV-1", AT)
    assert len(result["allocation_offsets"]) == 1
    assert len(source.mutations) == 5  # Offset, header insert, two lines, header posting.
    assert (
        command_db.execute(
            "SELECT sum(direction*gross_amount) FROM p2p.invoice_headers WHERE invoice_id=1 OR reverses_invoice_id=1"
        ).fetchone()[0]
        == 0
    )
    assert (
        command_db.execute(
            "SELECT sum(direction*allocated_amount) FROM p2p.invoice_payment_allocations WHERE invoice_id=1"
        ).fetchone()[0]
        == 0
    )
    assert (
        command_db.execute(
            "SELECT count(*) FROM p2p.invoice_lines WHERE invoice_id=%s", (result["invoice_id"],)
        ).fetchone()[0]
        == 2
    )
    assert (
        command_db.execute("SELECT status FROM p2p.invoice_headers WHERE invoice_id=1").fetchone()[
            0
        ]
        == "POSTED"
    )
    with pytest.raises(SourceValidationError, match="already has"):
        source.reverse_invoice(1, "INV-REV-AGAIN", AT)
    with pytest.raises(SourceValidationError, match="posted original"):
        source.reverse_invoice(result["invoice_id"], "REVERSE-REVERSAL", AT)


@pytest.mark.integration
def test_payment_reversal_offsets_cash_and_its_allocations(command_db):
    source = SourceCommands(command_db)
    result = source.reverse_payment(1, "PAY-REV-1", AT)
    assert len(result["allocation_offsets"]) == 1
    assert (
        command_db.execute(
            "SELECT sum(direction*payment_amount) FROM p2p.payment_headers WHERE payment_id=1 OR reverses_payment_id=1"
        ).fetchone()[0]
        == 0
    )
    assert (
        command_db.execute(
            "SELECT sum(direction*allocated_amount) FROM p2p.invoice_payment_allocations WHERE payment_id IN (1,%s)",
            (result["payment_id"],),
        ).fetchone()[0]
        == 0
    )
    assert (
        command_db.execute("SELECT status FROM p2p.payment_headers WHERE payment_id=1").fetchone()[
            0
        ]
        == "SETTLED"
    )
    with pytest.raises(SourceValidationError, match="already has"):
        source.reverse_payment(1, "PAY-REV-AGAIN", AT)
    with pytest.raises(SourceValidationError, match="settled original"):
        source.reverse_payment(result["payment_id"], "REVERSE-REVERSAL", AT)


@pytest.mark.integration
def test_deallocation_preserves_cash_and_is_one_time(command_db):
    source = SourceCommands(command_db)
    result = source.reverse_allocation(1, "DEALLOC-1", AT)
    assert (
        command_db.execute(
            "SELECT sum(direction*allocated_amount) FROM p2p.invoice_payment_allocations WHERE payment_id=1"
        ).fetchone()[0]
        == 0
    )
    assert command_db.execute(
        "SELECT payment_amount,status FROM p2p.payment_headers WHERE payment_id=1"
    ).fetchone() == (Decimal("300.00"), "SETTLED")
    with pytest.raises(SourceValidationError, match="already has"):
        source.reverse_allocation(1, "DEALLOC-AGAIN", AT)
    with pytest.raises(SourceValidationError, match="positive posted"):
        source.reverse_allocation(result["allocation_id"], "REVERSE-REVERSAL", AT)


@pytest.mark.integration
def test_overallocation_savepoint_and_pending_payment_rejection(command_db):
    source = SourceCommands(command_db)
    before = source_fingerprint(command_db)
    with pytest.raises(SourceValidationError, match="invoice_allocation_cap"):
        source.allocate_payment(1, 1, "96.00", "TOO-MUCH", AT)
    assert source.mutations == []
    assert source_fingerprint(command_db) == before
    with pytest.raises(SourceValidationError, match="settled original"):
        source.allocate_payment(2, 1, "1.00", "NOT-SETTLED", AT)


@pytest.mark.integration
def test_payment_cash_cap_is_independent_of_invoice_balance(command_db):
    source = SourceCommands(command_db)
    original = source._row("payment_headers", 1, lock=False)
    values = {key: value for key, value in original.items() if key != "payment_id"}
    values.update(payment_reference="SMALL-CASH", payment_amount=Decimal("5.00"))
    payment = source._insert("payment_headers", values)
    before = source_fingerprint(command_db)
    with pytest.raises(SourceValidationError, match="payment_allocation_cap"):
        source.allocate_payment(payment["payment_id"], 1, "6.00", "EXCEEDS-CASH", AT)
    assert source_fingerprint(command_db) == before


@pytest.mark.integration
def test_receipt_correction_cannot_break_inspection_chronology(command_db):
    source = SourceCommands(command_db)
    before = source_fingerprint(command_db)
    with pytest.raises(SourceValidationError, match="receipt_scope_and_chronology"):
        source.correct_receipt_line(
            1, "11.0000", "10.0000", "1.0000", "2026-01-09T12:00:00Z", "SYNTHETIC_DAMAGE"
        )
    assert source_fingerprint(command_db) == before
    source.correct_receipt_line(1, "11.0000", "10.0000", "1.0000", AT, "SYNTHETIC_DAMAGE")
    SourceCommands(command_db).validate_all()


@pytest.mark.integration
def test_invalid_timezone_is_reported_as_contract_failure(command_db):
    command_db.execute(
        "UPDATE p2p.business_units SET business_timezone='Invalid/Nowhere' WHERE business_unit_id=1"
    )
    with pytest.raises(SourceValidationError, match="business_timezone"):
        SourceCommands(command_db).validate_all()


@pytest.mark.integration
@pytest.mark.parametrize(
    "at,valid", [("2026-01-12T20:00:00Z", True), ("2026-01-12T17:00:00Z", False)]
)
def test_posting_business_date_uses_bu_timezone(command_db, at, valid):
    command_db.execute(
        "UPDATE p2p.business_units SET business_timezone='Asia/Kolkata' WHERE business_unit_id=1"
    )
    command_db.execute(
        "UPDATE p2p.invoice_headers SET invoice_date='2026-01-13' WHERE invoice_id=3"
    )
    source = SourceCommands(command_db)
    if valid:
        source.post_invoice(3, at)  # 01:30 on 13 January in Kolkata, still 12 January UTC.
        assert (
            command_db.execute(
                "SELECT status FROM p2p.invoice_headers WHERE invoice_id=3"
            ).fetchone()[0]
            == "POSTED"
        )
    else:
        with pytest.raises(SourceValidationError, match="invoice_posting_chronology"):
            source.post_invoice(3, at)
        assert (
            command_db.execute(
                "SELECT status FROM p2p.invoice_headers WHERE invoice_id=3"
            ).fetchone()[0]
            == "APPROVED"
        )


@pytest.mark.integration
def test_two_writers_cannot_overallocate_same_invoice(command_test_dsn):
    with psycopg.connect(command_test_dsn, autocommit=True) as setup:
        with setup.transaction():
            seed_commands_fixture(setup)
    barrier = Barrier(2)

    def writer(reference):
        with psycopg.connect(command_test_dsn, autocommit=True) as conn:
            barrier.wait(timeout=10)
            try:
                with conn.transaction():
                    SourceCommands(conn).allocate_payment(1, 1, "80.00", reference, AT)
                return "applied"
            except SourceValidationError:
                return "rejected"

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            outcomes = list(executor.map(writer, ("CONCURRENT-1", "CONCURRENT-2")))
        assert sorted(outcomes) == ["applied", "rejected"]
        with psycopg.connect(command_test_dsn) as check:
            assert check.execute(
                "SELECT sum(direction*allocated_amount) FROM p2p.invoice_payment_allocations WHERE invoice_id=1"
            ).fetchone()[0] == Decimal("100.00")
            SourceCommands(check).validate_all()
    finally:
        # Both schemas belong exclusively to this freshly-created test database.
        with psycopg.connect(command_test_dsn, autocommit=True) as cleanup:
            cleanup.execute("DROP SCHEMA IF EXISTS p2p_control CASCADE")
            cleanup.execute("DROP SCHEMA p2p CASCADE")
