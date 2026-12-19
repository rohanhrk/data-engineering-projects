"""Deterministic incremental plans and atomic, replay-safe source batches."""

from __future__ import annotations

import random
import re
from collections import Counter
from collections.abc import Mapping
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

from psycopg import Connection
from psycopg.types.json import Jsonb

from p2p_source.commands import (
    PRIMARY_KEYS,
    SourceCommands,
    SourceValidationError,
    content_hash,
    ensure_control_schema,
    json_value,
    utc_time,
)

DEFAULT_MIX = {
    "supplier_terms": 25,
    "po_status": 15,
    "promised_date": 20,
    "receipt_correction": 15,
    "draft_invoice_edit": 15,
    "late_business_invoice": 10,
}
COMMANDS = {
    "update_supplier_terms",
    "update_po_status",
    "revise_promised_date",
    "correct_receipt_line",
    "edit_draft_invoice_line",
    "post_invoice",
    "settle_payment",
    "allocate_payment",
    "reverse_allocation",
    "reverse_invoice",
    "reverse_payment",
    "create_late_draft_invoice",
    "create_draft_requisition_leaf",
    "delete_draft_requisition_leaf",
}


class BatchConflictError(SourceValidationError):
    """An existing batch ID was reused for a different plan."""


def _batch_id(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}", value):
        raise ValueError("batch_id must be 1-80 safe identifier characters")
    return value


def _reference_token(batch_id: str) -> str:
    return batch_id[:24] + "-" + content_hash(batch_id)[:12]


def _financial_fingerprint(source: SourceCommands, invoice_id: int, payment_id: int) -> str:
    """Include new root members and allocations that do not update their headers."""
    return content_hash(
        {
            "invoices": source._rows(
                """SELECT * FROM p2p.invoice_headers
            WHERE invoice_id=%s OR reverses_invoice_id=%s ORDER BY invoice_id""",
                (invoice_id, invoice_id),
            ),
            "payments": source._rows(
                """SELECT * FROM p2p.payment_headers
            WHERE payment_id=%s OR reverses_payment_id=%s ORDER BY payment_id""",
                (payment_id, payment_id),
            ),
            "allocations": source._rows(
                """SELECT * FROM p2p.invoice_payment_allocations
            WHERE invoice_id=%s OR payment_id IN
              (SELECT payment_id FROM p2p.payment_headers WHERE payment_id=%s OR reverses_payment_id=%s)
            ORDER BY allocation_id""",
                (invoice_id, payment_id, payment_id),
            ),
        }
    )


def eligible_allocation_pair(source: SourceCommands, at: datetime) -> dict[str, Any]:
    """Return a pair with cash and liability available, using original roots."""
    rows = source._rows(
        """
        WITH invoice_balance AS (
          SELECT i.*, i.gross_amount-COALESCE(a.amount,0) AS available
          FROM p2p.invoice_headers i
          LEFT JOIN (SELECT invoice_id,SUM(direction*allocated_amount) AS amount
                     FROM p2p.invoice_payment_allocations WHERE status='POSTED' GROUP BY invoice_id) a
            USING(invoice_id)
          WHERE i.document_type='INVOICE' AND i.status='POSTED' AND i.posted_at<=%s
            AND NOT EXISTS(SELECT 1 FROM p2p.invoice_headers r WHERE r.reverses_invoice_id=i.invoice_id)
        ), payment_balance AS (
          SELECT p.*, p.payment_amount-COALESCE(a.amount,0) AS available
          FROM p2p.payment_headers p
          LEFT JOIN (SELECT payment_id,SUM(direction*allocated_amount) AS amount
                     FROM p2p.invoice_payment_allocations WHERE status='POSTED' GROUP BY payment_id) a
            USING(payment_id)
          WHERE p.payment_type='DISBURSEMENT' AND p.status='SETTLED' AND p.settled_at<=%s
            AND NOT EXISTS(SELECT 1 FROM p2p.payment_headers r WHERE r.reverses_payment_id=p.payment_id)
        )
        SELECT i.invoice_id,p.payment_id,LEAST(i.available,p.available) AS available
        FROM invoice_balance i JOIN payment_balance p
          ON p.supplier_id=i.supplier_id AND p.business_unit_id=i.business_unit_id
             AND p.currency_code=i.currency_code
        WHERE i.available>=0.01 AND p.available>=0.01
        ORDER BY i.invoice_id,p.payment_id LIMIT 1
        """,
        (at, at),
    )
    if not rows:
        raise SourceValidationError(
            "No posted invoice / settled payment pair has available same-currency balance"
        )
    return rows[0]


def build_incremental_plan(
    conn: Connection,
    *,
    batch_id: str,
    operations: int = 100,
    seed: int = 43,
    at: str | datetime,
    delete_fixture_id: int,
    mix: Mapping[str, float] | None = None,
) -> dict[str, Any]:
    """Read-only plan with exactly 100-1000 expected business-row mutations.

    Mandatory coverage is one safe DELETE, one positive allocation, and each
    configured scenario family. Weighted remaining operations exercise different
    source tables. Planning does not write or prepare its prerequisite fixture.
    API callers must use a REPEATABLE READ / SERIALIZABLE snapshot if other writers
    may run concurrently. The CLI establishes a repeatable-read read-only transaction.
    """
    _batch_id(batch_id)
    if not 100 <= operations <= 1000:
        raise ValueError("An incremental plan must contain 100 to 1000 row operations")
    at = utc_time(at)
    weights = dict(DEFAULT_MIX if mix is None else mix)
    if set(weights) != set(DEFAULT_MIX) or any(
        not isinstance(v, (int, float)) or not 0 < v < 1e6 for v in weights.values()
    ):
        raise ValueError(
            f"mix must supply a positive finite weight for each of {sorted(DEFAULT_MIX)}"
        )
    rng = random.Random(seed)
    source = SourceCommands(conn)
    suppliers = source._rows(
        "SELECT * FROM p2p.suppliers WHERE status='ACTIVE' ORDER BY supplier_id LIMIT 100"
    )
    pos = source._rows(
        "SELECT * FROM p2p.purchase_order_headers WHERE status IN ('APPROVED','OPEN','CLOSED') ORDER BY purchase_order_id LIMIT 100"
    )
    po_lines = source._rows("""SELECT l.* FROM p2p.purchase_order_lines l
        JOIN p2p.purchase_order_headers p USING(purchase_order_id)
        WHERE l.original_promised_date IS NOT NULL AND l.promised_delivery_date IS NOT NULL
          AND l.status<>'CANCELLED' AND p.status IN ('APPROVED','OPEN','CLOSED')
        ORDER BY l.purchase_order_line_id LIMIT 100""")
    receipts = source._rows(
        """SELECT l.* FROM p2p.receipt_lines l JOIN p2p.receipt_headers h USING(receipt_id)
        WHERE h.status='INSPECTED' AND l.inspected_at IS NOT NULL AND l.inspected_at<=%s
        ORDER BY l.receipt_line_id LIMIT 100""",
        (at,),
    )
    drafts = source._rows("""SELECT l.* FROM p2p.invoice_lines l JOIN p2p.invoice_headers h USING(invoice_id)
        WHERE h.status='DRAFT' AND h.document_type='INVOICE'
        ORDER BY l.invoice_line_id LIMIT 100""")
    late_lines = source._rows(
        """SELECT l.*,p.ordered_at FROM p2p.purchase_order_lines l
        JOIN p2p.purchase_order_headers p USING(purchase_order_id)
        WHERE l.unit_price>=0.01 AND p.ordered_at<%s
          AND p.status IN ('APPROVED','OPEN','CLOSED') AND l.status<>'CANCELLED'
        ORDER BY l.purchase_order_line_id LIMIT 100""",
        (at - timedelta(days=31),),
    )
    for name, candidates in (
        ("suppliers", suppliers),
        ("POs", pos),
        ("promised-date lines", po_lines),
        ("inspected receipts", receipts),
        ("draft invoices", drafts),
        ("older PO lines", late_lines),
    ):
        if not candidates:
            raise SourceValidationError(f"Baseline lacks eligible {name} for incremental scenario")
    fixture = source._row("requisition_lines", delete_fixture_id, lock=False)
    parent = source._row("requisition_headers", fixture["requisition_id"], lock=False)
    if parent["status"] != "DRAFT" or not parent["requisition_number"].startswith("CDC-DELETE-"):
        raise SourceValidationError(
            "First prepare a designated DELETE fixture in a separate commit"
        )

    commands: list[dict[str, Any]] = []
    preconditions: dict[tuple[str, int], dict[str, Any]] = {}
    row_operations = 0

    def expect(table: str, row: dict[str, Any]) -> None:
        record_id = row[PRIMARY_KEYS[table]]
        # Fetch untouched database state; planner copies can already be advanced.
        key = (table, record_id)
        if key not in preconditions:
            original = source._row(table, record_id, lock=False)
            preconditions[key] = {
                "table_name": table,
                "record_id": record_id,
                "hash": content_hash(original),
            }

    def add(command: str, scenario: str, arguments: dict[str, Any], count: int) -> None:
        nonlocal row_operations
        commands.append(
            {
                "command": command,
                "scenario": scenario,
                "arguments": json_value(arguments),
                "expected_mutations": count,
            }
        )
        row_operations += count

    expect("requisition_lines", fixture)
    expect("requisition_headers", parent)
    add(
        "delete_draft_requisition_leaf",
        "separately_committed_safe_delete",
        {"requisition_line_id": delete_fixture_id},
        1,
    )
    pair = eligible_allocation_pair(source, at)
    financial_precondition = {
        "invoice_id": pair["invoice_id"],
        "payment_id": pair["payment_id"],
        "hash": _financial_fingerprint(source, pair["invoice_id"], pair["payment_id"]),
    }
    for table, key in (("invoice_headers", "invoice_id"), ("payment_headers", "payment_id")):
        expect(table, source._row(table, pair[key], lock=False))
    add(
        "allocate_payment",
        "partial_payment_allocation",
        {
            "payment_id": pair["payment_id"],
            "invoice_id": pair["invoice_id"],
            "amount": min(Decimal("25.00"), pair["available"]),
            "reference": f"INC-{_reference_token(batch_id)}-ALLOC",
            "at": at,
        },
        1,
    )

    def add_family(family: str) -> None:
        if family == "supplier_terms":
            row = rng.choice(suppliers)
            expect("suppliers", row)
            row["payment_terms_days"] = rng.choice(
                [v for v in (0, 15, 30, 45, 60) if v != row["payment_terms_days"]]
            )
            add(
                "update_supplier_terms",
                family,
                {
                    "supplier_id": row["supplier_id"],
                    "payment_terms_days": row["payment_terms_days"],
                },
                1,
            )
        elif family == "po_status":
            row = rng.choice(pos)
            expect("purchase_order_headers", row)
            row["status"] = "CLOSED" if row["status"] == "OPEN" else "OPEN"
            add(
                "update_po_status",
                family,
                {"purchase_order_id": row["purchase_order_id"], "status": row["status"], "at": at},
                1,
            )
        elif family == "promised_date":
            row = rng.choice(po_lines)
            expect("purchase_order_lines", row)
            row["promised_delivery_date"] += timedelta(days=rng.choice((1, 2, 3)))
            add(
                "revise_promised_date",
                family,
                {
                    "purchase_order_line_id": row["purchase_order_line_id"],
                    "promised_delivery_date": row["promised_delivery_date"],
                },
                1,
            )
        elif family == "receipt_correction":
            row = rng.choice(receipts)
            expect("receipt_lines", row)
            expect("receipt_headers", source._row("receipt_headers", row["receipt_id"], lock=False))
            row["received_quantity"] += Decimal("0.0100")
            row["accepted_quantity"] += Decimal("0.0100")
            add(
                "correct_receipt_line",
                family,
                {
                    "receipt_line_id": row["receipt_line_id"],
                    "received_quantity": row["received_quantity"],
                    "accepted_quantity": row["accepted_quantity"],
                    "rejected_quantity": row["rejected_quantity"],
                    "rejection_reason": row["rejection_reason"],
                    "inspected_at": at,
                },
                1,
            )
        elif family == "draft_invoice_edit":
            row = rng.choice(drafts)
            expect("invoice_lines", row)
            expect("invoice_headers", source._row("invoice_headers", row["invoice_id"], lock=False))
            row["unit_price"] += Decimal("0.010000")
            add(
                "edit_draft_invoice_line",
                family,
                {"invoice_line_id": row["invoice_line_id"], "unit_price": row["unit_price"]},
                2,
            )
        elif family == "late_business_invoice":
            row = rng.choice(late_lines)
            expect("purchase_order_lines", row)
            expect(
                "purchase_order_headers",
                source._row("purchase_order_headers", row["purchase_order_id"], lock=False),
            )
            add(
                "create_late_draft_invoice",
                family,
                {
                    "purchase_order_line_id": row["purchase_order_line_id"],
                    "reference": f"INC-{_reference_token(batch_id)}-L{len(commands) + 1}",
                    "invoice_date": at.date() - timedelta(days=30),
                    "at": at,
                },
                2,
            )
        else:
            raise ValueError(f"Unknown scenario family {family}")

    for family in weights:
        add_family(family)
    while row_operations < operations:
        remaining = operations - row_operations
        options = [
            name
            for name in weights
            if remaining >= 2 or name not in {"draft_invoice_edit", "late_business_invoice"}
        ]
        selected = rng.choices(options, weights=[weights[name] for name in options], k=1)[0]
        add_family(selected)
    return {
        "format_version": 1,
        "kind": "incremental",
        "batch_id": batch_id,
        "seed": seed,
        "at": at.isoformat(),
        "planned_operations": operations,
        "mix": weights,
        "commands": commands,
        "preconditions": [preconditions[key] for key in sorted(preconditions)],
        "financial_preconditions": [financial_precondition],
        "scenario_command_counts": dict(sorted(Counter(c["scenario"] for c in commands).items())),
        "note": "Late business dates are source fixtures; this does not simulate reordered CDC objects.",
    }


def prepare_delete_plan(*, batch_id: str, at: str | datetime) -> dict[str, Any]:
    _batch_id(batch_id)
    at = utc_time(at)
    return {
        "format_version": 1,
        "kind": "delete_fixture",
        "batch_id": batch_id,
        "at": at.isoformat(),
        "planned_operations": 2,
        "preconditions": [],
        "commands": [
            {
                "command": "create_draft_requisition_leaf",
                "scenario": "prepare_safe_delete",
                "arguments": {"reference": batch_id, "at": at.isoformat()},
                "expected_mutations": 2,
            }
        ],
    }


def apply_incremental_batch(conn: Connection, plan: Mapping[str, Any]) -> dict[str, Any]:
    """Atomic business rows + event ledger + batch marker; replay returns prior IDs.

    With an autocommit connection this function commits one transaction. Inside a
    caller transaction it creates a savepoint and the caller retains commit control.
    Identity sequences can have gaps after rollback; source IDs are never reused.
    """
    if plan.get("format_version") != 1:
        raise ValueError("Unsupported incremental plan format")
    batch_id = _batch_id(str(plan["batch_id"]))
    expected = int(plan["planned_operations"])
    commands = plan["commands"]
    if not 1 <= expected <= 1000 or not commands:
        raise ValueError("Plan must contain 1-1000 row operations")
    if sum(int(c["expected_mutations"]) for c in commands) != expected:
        raise ValueError("Plan row-operation total does not match its commands")
    if any(c["command"] not in COMMANDS for c in commands):
        raise ValueError("Plan contains an unapproved source command")
    plan_hash = content_hash(dict(plan))
    with conn.transaction():
        source = SourceCommands(conn, validate_on_change=False)
        source._lock()
        ensure_control_schema(conn)
        existing = source._rows(
            "SELECT * FROM p2p_control.batch_ledger WHERE batch_id=%s FOR UPDATE", (batch_id,)
        )
        if existing:
            row = existing[0]
            if row["plan_hash"] != plan_hash:
                raise BatchConflictError(
                    "Batch ID already exists with a different plan fingerprint"
                )
            if row["status"] != "APPLIED":
                raise BatchConflictError(
                    "An unexpected incomplete ledger row requires investigation"
                )
            return {
                "batch_id": batch_id,
                "plan_hash": plan_hash,
                "replayed": True,
                "actual_operations": row["actual_operations"],
                "operation_counts": row["operation_counts"],
                "command_results": row["command_results"],
            }
        for condition in plan.get("preconditions", []):
            actual = source._row(condition["table_name"], int(condition["record_id"]))
            if content_hash(actual) != condition["hash"]:
                raise BatchConflictError(
                    f"Plan is stale: {condition['table_name']} record {condition['record_id']}"
                )
        for condition in plan.get("financial_preconditions", []):
            if (
                _financial_fingerprint(source, condition["invoice_id"], condition["payment_id"])
                != condition["hash"]
            ):
                raise BatchConflictError(
                    "Plan is stale: financial root membership or allocation balance changed"
                )
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO p2p_control.batch_ledger
                (batch_id,plan_hash,status,planned_operations) VALUES(%s,%s,'RUNNING',%s)""",
                (batch_id, plan_hash, expected),
            )
        results = []
        ledger_events = []
        for command_index, command in enumerate(commands, start=1):
            start = len(source.mutations)
            result = getattr(source, command["command"])(**command["arguments"])
            emitted = source.mutations[start:]
            if len(emitted) != int(command["expected_mutations"]):
                raise SourceValidationError(
                    f"Unexpected mutation count for command {command_index}"
                )
            results.append(
                {
                    "command_index": command_index,
                    "command": command["command"],
                    "result": json_value(result),
                }
            )
            for event in emitted:
                ledger_events.append(
                    (
                        batch_id,
                        len(ledger_events) + 1,
                        command_index,
                        command["scenario"],
                        event.table_name,
                        event.record_id,
                        event.operation,
                        event.before_hash,
                        event.after_hash,
                    )
                )
        source.validate_all()
        if len(ledger_events) != expected:
            raise SourceValidationError("Actual DML count differs from the approved plan")
        counts = dict(sorted(Counter(event.operation for event in source.mutations).items()))
        with conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO p2p_control.event_ledger
                (batch_id,event_index,command_index,scenario,table_name,record_id,operation,before_hash,after_hash)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                ledger_events,
            )
            cur.execute(
                """UPDATE p2p_control.batch_ledger
                SET status='APPLIED',committed_at=clock_timestamp(),actual_operations=%s,
                    operation_counts=%s,command_results=%s WHERE batch_id=%s""",
                (len(ledger_events), Jsonb(counts), Jsonb(results), batch_id),
            )
        return {
            "batch_id": batch_id,
            "plan_hash": plan_hash,
            "replayed": False,
            "actual_operations": len(ledger_events),
            "operation_counts": counts,
            "command_results": results,
        }
