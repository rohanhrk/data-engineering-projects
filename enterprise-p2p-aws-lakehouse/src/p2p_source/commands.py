"""Transactional source commands; callers own transaction and commit boundaries.

This pilot serializes cooperating source writers with a transaction advisory lock,
then locks affected document roots. This deliberately favors correctness over OLTP
write throughput. Every mutation is observed through RETURNING for the CDC oracle.
Direct ad-hoc SQL is outside this application contract; database constraints and
immutability triggers provide the complementary row-level defenses.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from functools import wraps
from typing import Any

from psycopg import Connection, sql
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row

PRIMARY_KEYS = {
    "business_units": "business_unit_id",
    "departments": "department_id",
    "employees": "employee_id",
    "suppliers": "supplier_id",
    "items": "item_id",
    "warehouses": "warehouse_id",
    "requisition_headers": "requisition_id",
    "requisition_lines": "requisition_line_id",
    "purchase_order_headers": "purchase_order_id",
    "purchase_order_lines": "purchase_order_line_id",
    "receipt_headers": "receipt_id",
    "receipt_lines": "receipt_line_id",
    "invoice_headers": "invoice_id",
    "invoice_lines": "invoice_line_id",
    "payment_headers": "payment_id",
    "invoice_payment_allocations": "allocation_id",
}
SOURCE_WRITE_LOCK = 7_214_703_291
CENT = Decimal("0.01")
QUANTITY = Decimal("0.0001")
PRICE = Decimal("0.000001")


class SourceValidationError(ValueError):
    """A business transaction violates the source contract."""


def transactional_command(function):
    """Savepoint a command so caught validation errors cannot leave partial writes."""

    @wraps(function)
    def wrapped(self, *args, **kwargs):
        if self.conn.info.transaction_status != TransactionStatus.INTRANS:
            raise SourceValidationError("Call source commands inside 'with conn.transaction()'")
        mutation_start = len(self.mutations)
        try:
            with self.conn.transaction():
                return function(self, *args, **kwargs)
        except Exception:
            del self.mutations[mutation_start:]
            raise

    return wrapped


def json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(k): json_value(v) for k, v in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [json_value(item) for item in value]
    return value


def canonical_json(value: Any) -> str:
    return json.dumps(json_value(value), sort_keys=True, separators=(",", ":"), allow_nan=False)


def content_hash(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def decimal_value(value: Any, scale: Decimal = CENT) -> Decimal:
    result = Decimal(str(value))
    if not result.is_finite():
        raise SourceValidationError("Amounts and quantities must be finite decimals")
    rounded = result.quantize(scale, rounding=ROUND_HALF_UP)
    if result != rounded:
        raise SourceValidationError(f"Value {result} exceeds supported precision {scale}")
    return rounded


def utc_time(value: datetime | str) -> datetime:
    result = (
        datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    )
    if result.tzinfo is None or result.utcoffset() is None:
        raise SourceValidationError("A timezone-aware operation timestamp is required")
    return result.astimezone(UTC)


@dataclass(frozen=True)
class Mutation:
    table_name: str
    record_id: int
    operation: str
    before_hash: str | None
    after_hash: str | None


# Each query returns at most one example. These are set-based checks so the same
# validation can run after an 86,872-row load, not one query for every document.
CROSS_ROW_CHECKS: tuple[tuple[str, str], ...] = (
    (
        "business_timezone",
        """
        SELECT b.business_unit_id AS record_id FROM p2p.business_units b
        WHERE NOT EXISTS(SELECT 1 FROM pg_timezone_names z WHERE z.name=b.business_timezone) LIMIT 1""",
    ),
    (
        "requester_business_unit",
        """
        SELECT r.requisition_id AS record_id FROM p2p.requisition_headers r
        JOIN p2p.employees e ON e.employee_id=r.requester_employee_id
        JOIN p2p.departments d ON d.department_id=e.department_id
        LEFT JOIN p2p.employees a ON a.employee_id=r.approver_employee_id
        LEFT JOIN p2p.departments ad ON ad.department_id=a.department_id
        WHERE d.business_unit_id<>r.business_unit_id
           OR (ad.business_unit_id IS NOT NULL AND ad.business_unit_id<>r.business_unit_id) LIMIT 1""",
    ),
    (
        "requisition_line_scope_and_date",
        """
        SELECT l.requisition_line_id AS record_id FROM p2p.requisition_lines l
        JOIN p2p.requisition_headers h USING(requisition_id)
        JOIN p2p.departments d ON d.department_id=l.charge_department_id
        JOIN p2p.business_units b ON b.business_unit_id=h.business_unit_id
        WHERE d.business_unit_id<>h.business_unit_id
           OR l.required_by_date < (h.requested_at AT TIME ZONE b.business_timezone)::date LIMIT 1""",
    ),
    (
        "buyer_business_unit",
        """
        SELECT h.purchase_order_id AS record_id FROM p2p.purchase_order_headers h
        JOIN p2p.employees e ON e.employee_id=h.buyer_employee_id
        JOIN p2p.departments d ON d.department_id=e.department_id
        WHERE d.business_unit_id<>h.business_unit_id LIMIT 1""",
    ),
    (
        "purchase_order_line_scope",
        """
        SELECT l.purchase_order_line_id AS record_id FROM p2p.purchase_order_lines l
        JOIN p2p.purchase_order_headers h USING(purchase_order_id)
        JOIN p2p.departments d ON d.department_id=l.charge_department_id
        JOIN p2p.warehouses w USING(warehouse_id)
        LEFT JOIN p2p.requisition_lines rl USING(requisition_line_id)
        LEFT JOIN p2p.requisition_headers rh ON rh.requisition_id=rl.requisition_id
        WHERE d.business_unit_id<>h.business_unit_id OR w.business_unit_id<>h.business_unit_id
           OR (rl.requisition_line_id IS NOT NULL AND
              (rl.item_id<>l.item_id OR rh.business_unit_id<>h.business_unit_id
               OR rh.currency_code<>h.currency_code)) LIMIT 1""",
    ),
    (
        "purchase_order_promises",
        """
        SELECT l.purchase_order_line_id AS record_id FROM p2p.purchase_order_lines l
        JOIN p2p.purchase_order_headers h USING(purchase_order_id)
        JOIN p2p.business_units b ON b.business_unit_id=h.business_unit_id
        WHERE (h.status IN ('APPROVED','OPEN') AND l.status<>'CANCELLED'
               AND (l.original_promised_date IS NULL OR l.promised_delivery_date IS NULL))
           OR l.original_promised_date < (h.ordered_at AT TIME ZONE b.business_timezone)::date
           OR l.promised_delivery_date < (h.ordered_at AT TIME ZONE b.business_timezone)::date LIMIT 1""",
    ),
    (
        "receipt_scope_and_chronology",
        """
        SELECT l.receipt_line_id AS record_id FROM p2p.receipt_lines l
        JOIN p2p.receipt_headers r USING(receipt_id)
        JOIN p2p.purchase_order_lines pl USING(purchase_order_line_id)
        JOIN p2p.purchase_order_headers p USING(purchase_order_id)
        JOIN p2p.warehouses w ON w.warehouse_id=r.warehouse_id
        WHERE r.business_unit_id<>p.business_unit_id OR r.supplier_id<>p.supplier_id
           OR r.warehouse_id<>pl.warehouse_id OR w.business_unit_id<>r.business_unit_id
           OR r.received_at<p.ordered_at OR l.inspected_at<r.received_at
           OR (r.status='INSPECTED' AND
              (l.inspected_at IS NULL OR l.accepted_quantity+l.rejected_quantity<>l.received_quantity))
        LIMIT 1""",
    ),
    (
        "invoice_line_scope",
        """
        SELECT l.invoice_line_id AS record_id FROM p2p.invoice_lines l
        JOIN p2p.invoice_headers h USING(invoice_id)
        JOIN p2p.purchase_order_lines pl USING(purchase_order_line_id)
        JOIN p2p.purchase_order_headers p USING(purchase_order_id)
        WHERE h.business_unit_id<>p.business_unit_id OR h.supplier_id<>p.supplier_id
           OR h.currency_code<>p.currency_code OR l.item_id<>pl.item_id LIMIT 1""",
    ),
    (
        "invoice_header_line_totals",
        """
        SELECT h.invoice_id AS record_id FROM p2p.invoice_headers h
        LEFT JOIN p2p.invoice_lines l USING(invoice_id)
        GROUP BY h.invoice_id
        HAVING COUNT(l.invoice_line_id)=0 OR h.net_amount<>SUM(l.net_amount)
            OR h.tax_amount<>SUM(l.tax_amount) OR h.freight_amount<>SUM(l.allocated_freight_amount)
            OR h.gross_amount<>SUM(l.gross_amount) LIMIT 1""",
    ),
    (
        "invoice_posting_chronology",
        """
        SELECT h.invoice_id AS record_id FROM p2p.invoice_headers h
        JOIN p2p.business_units b USING(business_unit_id)
        WHERE h.posted_at IS NOT NULL AND (h.posted_at AT TIME ZONE b.business_timezone)::date<h.invoice_date LIMIT 1""",
    ),
    (
        "nonempty_active_documents",
        """
        SELECT 'requisition:'||h.requisition_id AS record_id FROM p2p.requisition_headers h
        WHERE h.status IN ('SUBMITTED','APPROVED','CLOSED')
          AND NOT EXISTS(SELECT 1 FROM p2p.requisition_lines l WHERE l.requisition_id=h.requisition_id)
        UNION ALL
        SELECT 'purchase_order:'||h.purchase_order_id FROM p2p.purchase_order_headers h
        WHERE h.status IN ('APPROVED','OPEN','CLOSED')
          AND NOT EXISTS(SELECT 1 FROM p2p.purchase_order_lines l WHERE l.purchase_order_id=h.purchase_order_id)
        UNION ALL
        SELECT 'receipt:'||h.receipt_id FROM p2p.receipt_headers h
        WHERE h.status<>'VOID'
          AND NOT EXISTS(SELECT 1 FROM p2p.receipt_lines l WHERE l.receipt_id=h.receipt_id)
        LIMIT 1""",
    ),
    (
        "invoice_reversal_header_mirror",
        """
        SELECT r.invoice_id AS record_id FROM p2p.invoice_headers r
        JOIN p2p.invoice_headers o ON o.invoice_id=r.reverses_invoice_id
        WHERE o.document_type<>'INVOICE' OR o.status<>'POSTED'
           OR r.business_unit_id<>o.business_unit_id OR r.supplier_id<>o.supplier_id
           OR r.currency_code<>o.currency_code OR r.net_amount<>o.net_amount
           OR r.tax_amount<>o.tax_amount OR r.freight_amount<>o.freight_amount
           OR r.gross_amount<>o.gross_amount OR r.due_date<>o.due_date
           OR r.agreed_payment_terms_days<>o.agreed_payment_terms_days
           OR (r.status='POSTED' AND r.posted_at<o.posted_at) LIMIT 1""",
    ),
    (
        "invoice_reversal_line_mirror",
        """
        SELECT r.invoice_line_id AS record_id FROM p2p.invoice_lines r
        JOIN p2p.invoice_headers h ON h.invoice_id=r.invoice_id
        LEFT JOIN p2p.invoice_lines o ON o.invoice_line_id=r.reverses_invoice_line_id
        WHERE (h.document_type='INVOICE' AND r.reverses_invoice_line_id IS NOT NULL)
           OR (h.document_type='REVERSAL' AND
               (o.invoice_line_id IS NULL OR o.invoice_id<>h.reverses_invoice_id
                OR r.purchase_order_line_id<>o.purchase_order_line_id OR r.item_id<>o.item_id
                OR r.line_number<>o.line_number OR r.invoiced_quantity<>o.invoiced_quantity
                OR r.unit_price<>o.unit_price OR r.line_discount_amount<>o.line_discount_amount
                OR r.net_amount<>o.net_amount OR r.tax_amount<>o.tax_amount
                OR r.allocated_freight_amount<>o.allocated_freight_amount
                OR r.gross_amount<>o.gross_amount)) LIMIT 1""",
    ),
    (
        "invoice_reversal_line_coverage",
        """
        SELECT r.invoice_id AS record_id FROM p2p.invoice_headers r
        WHERE r.document_type='REVERSAL' AND
           (SELECT COUNT(*) FROM p2p.invoice_lines l WHERE l.invoice_id=r.invoice_id)<>
           (SELECT COUNT(*) FROM p2p.invoice_lines l WHERE l.invoice_id=r.reverses_invoice_id)
        LIMIT 1""",
    ),
    (
        "payment_reversal_mirror",
        """
        SELECT r.payment_id AS record_id FROM p2p.payment_headers r
        JOIN p2p.payment_headers o ON o.payment_id=r.reverses_payment_id
        WHERE o.payment_type<>'DISBURSEMENT' OR o.status<>'SETTLED'
           OR r.business_unit_id<>o.business_unit_id OR r.supplier_id<>o.supplier_id
           OR r.currency_code<>o.currency_code OR r.payment_amount<>o.payment_amount
           OR r.payment_method<>o.payment_method
           OR (r.status='SETTLED' AND r.settled_at<o.settled_at) LIMIT 1""",
    ),
    (
        "payment_settlement_chronology",
        """
        SELECT h.payment_id AS record_id FROM p2p.payment_headers h
        JOIN p2p.business_units b USING(business_unit_id)
        WHERE h.settled_at IS NOT NULL AND (h.settled_at AT TIME ZONE b.business_timezone)::date<h.payment_date LIMIT 1""",
    ),
    (
        "allocation_scope_and_eligibility",
        """
        SELECT a.allocation_id AS record_id FROM p2p.invoice_payment_allocations a
        JOIN p2p.invoice_headers i USING(invoice_id)
        JOIN p2p.payment_headers p USING(payment_id)
        WHERE i.business_unit_id<>p.business_unit_id OR i.supplier_id<>p.supplier_id
           OR i.currency_code<>p.currency_code OR i.document_type<>'INVOICE'
           OR (a.status='POSTED' AND
              (i.status<>'POSTED' OR p.status<>'SETTLED'
               OR a.allocated_at<i.posted_at OR a.allocated_at<p.settled_at
               OR (a.direction=1 AND p.payment_type<>'DISBURSEMENT'))) LIMIT 1""",
    ),
    (
        "allocation_reversal_mirror",
        """
        SELECT r.allocation_id AS record_id FROM p2p.invoice_payment_allocations r
        LEFT JOIN p2p.invoice_payment_allocations o ON o.allocation_id=r.reverses_allocation_id
        JOIN p2p.payment_headers rp ON rp.payment_id=r.payment_id
        WHERE r.direction=-1 AND
          (o.allocation_id IS NULL OR o.direction<>1 OR o.status<>'POSTED'
           OR r.invoice_id<>o.invoice_id OR r.allocated_amount<>o.allocated_amount
           OR r.allocated_at<o.allocated_at
           OR NOT(r.payment_id=o.payment_id OR
                  (rp.payment_type='REVERSAL' AND rp.reverses_payment_id=o.payment_id))) LIMIT 1""",
    ),
    (
        "invoice_allocation_cap",
        """
        WITH liability AS (
          SELECT COALESCE(reverses_invoice_id,invoice_id) AS root,
                 SUM(CASE WHEN status='POSTED' THEN direction*gross_amount ELSE 0 END) AS amount
          FROM p2p.invoice_headers GROUP BY 1
        ), allocated AS (
          SELECT invoice_id AS root, SUM(direction*allocated_amount) AS amount
          FROM p2p.invoice_payment_allocations WHERE status='POSTED' GROUP BY 1
        )
        SELECT l.root AS record_id FROM liability l LEFT JOIN allocated a USING(root)
        WHERE COALESCE(a.amount,0)<0 OR l.amount<0 OR COALESCE(a.amount,0)>l.amount LIMIT 1""",
    ),
    (
        "payment_allocation_cap",
        """
        WITH cash AS (
          SELECT COALESCE(reverses_payment_id,payment_id) AS root,
                 SUM(CASE WHEN status='SETTLED' THEN direction*payment_amount ELSE 0 END) AS amount
          FROM p2p.payment_headers GROUP BY 1
        ), allocated AS (
          SELECT COALESCE(p.reverses_payment_id,p.payment_id) AS root,
                 SUM(a.direction*a.allocated_amount) AS amount
          FROM p2p.invoice_payment_allocations a JOIN p2p.payment_headers p USING(payment_id)
          WHERE a.status='POSTED' GROUP BY 1
        )
        SELECT c.root AS record_id FROM cash c LEFT JOIN allocated a USING(root)
        WHERE COALESCE(a.amount,0)<0 OR c.amount<0 OR COALESCE(a.amount,0)>c.amount LIMIT 1""",
    ),
)


def ensure_control_schema(conn: Connection) -> None:
    """Create control tables outside the 16-table business capture schema."""
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS p2p_control")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS p2p_control.batch_ledger (
              batch_id TEXT PRIMARY KEY,
              plan_hash CHAR(64) NOT NULL,
              status TEXT NOT NULL CHECK(status IN ('RUNNING','APPLIED')),
              started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
              committed_at TIMESTAMPTZ,
              planned_operations INTEGER NOT NULL CHECK(planned_operations>0),
              actual_operations INTEGER,
              operation_counts JSONB,
              command_results JSONB
            )""")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS p2p_control.event_ledger (
              batch_id TEXT NOT NULL REFERENCES p2p_control.batch_ledger(batch_id),
              event_index INTEGER NOT NULL,
              command_index INTEGER NOT NULL,
              scenario TEXT NOT NULL,
              table_name TEXT NOT NULL,
              record_id BIGINT NOT NULL,
              operation CHAR(1) NOT NULL CHECK(operation IN ('I','U','D')),
              before_hash CHAR(64),
              after_hash CHAR(64),
              recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
              PRIMARY KEY(batch_id,event_index),
              CHECK((operation='I' AND before_hash IS NULL AND after_hash IS NOT NULL)
                 OR (operation='U' AND before_hash IS NOT NULL AND after_hash IS NOT NULL)
                 OR (operation='D' AND before_hash IS NOT NULL AND after_hash IS NULL))
            )""")


class SourceCommands:
    """Write commands inside a caller-owned transaction; never commits itself."""

    def __init__(self, conn: Connection, *, validate_on_change: bool = True):
        self.conn = conn
        self.validate_on_change = validate_on_change
        self.mutations: list[Mutation] = []

    def _rows(self, query: Any, params: Any = None) -> list[dict[str, Any]]:
        with self.conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, params)
            return list(cur.fetchall())

    def _lock(self) -> None:
        # Lock held until the surrounding transaction commits or rolls back.
        self._rows("SELECT pg_advisory_xact_lock(%s)", (SOURCE_WRITE_LOCK,))

    def _business_date(self, business_unit_id: int, at: datetime) -> date:
        rows = self._rows(
            """SELECT (%s AT TIME ZONE business_timezone)::date AS business_date
                            FROM p2p.business_units WHERE business_unit_id=%s""",
            (at, business_unit_id),
        )
        if not rows:
            raise SourceValidationError("Missing business unit")
        return rows[0]["business_date"]

    def _row(self, table: str, record_id: int, *, lock: bool = True) -> dict[str, Any]:
        pk = PRIMARY_KEYS[table]
        query = sql.SQL("SELECT * FROM {} WHERE {}=%s{}").format(
            sql.Identifier("p2p", table), sql.Identifier(pk), sql.SQL(" FOR UPDATE" if lock else "")
        )
        rows = self._rows(query, (record_id,))
        if not rows:
            raise SourceValidationError(f"Missing {table} record {record_id}")
        return rows[0]

    def _insert(self, table: str, values: Mapping[str, Any]) -> dict[str, Any]:
        if table not in PRIMARY_KEYS:
            raise SourceValidationError("Unapproved source table")
        columns = list(values)
        query = sql.SQL("INSERT INTO {} ({}) VALUES ({}) RETURNING *").format(
            sql.Identifier("p2p", table),
            sql.SQL(",").join(map(sql.Identifier, columns)),
            sql.SQL(",").join(sql.Placeholder() for _ in columns),
        )
        row = self._rows(query, tuple(values[c] for c in columns))[0]
        self.mutations.append(
            Mutation(table, row[PRIMARY_KEYS[table]], "I", None, content_hash(row))
        )
        return row

    def _update(self, table: str, record_id: int, values: Mapping[str, Any]) -> dict[str, Any]:
        before = self._row(table, record_id)
        columns = list(values)
        if not columns or PRIMARY_KEYS[table] in columns or "created_at" in columns:
            raise SourceValidationError("Invalid mutable field selection")
        query = sql.SQL("UPDATE {} SET {} WHERE {}=%s RETURNING *").format(
            sql.Identifier("p2p", table),
            sql.SQL(",").join(sql.SQL("{}=%s").format(sql.Identifier(c)) for c in columns),
            sql.Identifier(PRIMARY_KEYS[table]),
        )
        row = self._rows(query, (*[values[c] for c in columns], record_id))[0]
        self.mutations.append(
            Mutation(table, record_id, "U", content_hash(before), content_hash(row))
        )
        return row

    def _finish(self, result: Any) -> Any:
        if self.validate_on_change:
            self.validate_all()
        return result

    def validate_all(self) -> None:
        """Validate final cross-row state. Row checks and FKs are enforced by DDL."""
        for rule, query in CROSS_ROW_CHECKS:
            examples = self._rows(query)
            if examples:
                raise SourceValidationError(f"{rule}: record {examples[0]['record_id']}")

    @transactional_command
    def update_supplier_terms(self, supplier_id: int, payment_terms_days: int) -> dict[str, Any]:
        self._lock()
        if type(payment_terms_days) is not int or not 0 <= payment_terms_days <= 365:
            raise SourceValidationError("Payment terms must be between 0 and 365 days")
        row = self._update(
            "suppliers", supplier_id, {"payment_terms_days": int(payment_terms_days)}
        )
        return self._finish({"supplier_id": row["supplier_id"]})

    @transactional_command
    def update_po_status(
        self, purchase_order_id: int, status: str, at: str | datetime
    ) -> dict[str, Any]:
        self._lock()
        row = self._row("purchase_order_headers", purchase_order_id)
        allowed = {
            "DRAFT": {"APPROVED", "CANCELLED"},
            "APPROVED": {"OPEN", "CANCELLED"},
            "OPEN": {"CLOSED", "CANCELLED"},
            "CLOSED": {"OPEN"},
            "CANCELLED": set(),
        }
        if status not in allowed[row["status"]]:
            raise SourceValidationError(
                f"PO transition {row['status']} -> {status} is not permitted"
            )
        changes: dict[str, Any] = {"status": status}
        if status == "APPROVED":
            changes["approved_at"] = utc_time(at)
        if status == "CANCELLED":
            activity = self._rows(
                """
                SELECT l.purchase_order_line_id FROM p2p.purchase_order_lines l
                WHERE l.purchase_order_id=%s AND (
                  EXISTS(SELECT 1 FROM p2p.receipt_lines r JOIN p2p.receipt_headers h USING(receipt_id)
                         WHERE r.purchase_order_line_id=l.purchase_order_line_id AND h.status<>'VOID')
                  OR EXISTS(SELECT 1 FROM p2p.invoice_lines i JOIN p2p.invoice_headers h USING(invoice_id)
                         WHERE i.purchase_order_line_id=l.purchase_order_line_id AND h.status='POSTED'))
                LIMIT 1""",
                (purchase_order_id,),
            )
            if activity:
                raise SourceValidationError(
                    "A PO with eligible receipt/invoice activity cannot be cancelled"
                )
        self._update("purchase_order_headers", purchase_order_id, changes)
        return self._finish({"purchase_order_id": purchase_order_id})

    @transactional_command
    def revise_promised_date(
        self, purchase_order_line_id: int, promised_delivery_date: str | date
    ) -> dict[str, Any]:
        self._lock()
        row = self._row("purchase_order_lines", purchase_order_line_id)
        self._row("purchase_order_headers", row["purchase_order_id"])
        value = (
            date.fromisoformat(promised_delivery_date)
            if isinstance(promised_delivery_date, str)
            else promised_delivery_date
        )
        changes = {"promised_delivery_date": value}
        if row["original_promised_date"] is None:
            changes["original_promised_date"] = value
        self._update("purchase_order_lines", purchase_order_line_id, changes)
        return self._finish({"purchase_order_line_id": purchase_order_line_id})

    @transactional_command
    def correct_receipt_line(
        self,
        receipt_line_id: int,
        received_quantity: Any,
        accepted_quantity: Any,
        rejected_quantity: Any,
        inspected_at: str | datetime | None = None,
        rejection_reason: str | None = None,
    ) -> dict[str, Any]:
        self._lock()
        row = self._row("receipt_lines", receipt_line_id)
        header = self._row("receipt_headers", row["receipt_id"])
        if header["status"] == "VOID":
            raise SourceValidationError("Void receipt cannot be corrected")
        values = {
            "received_quantity": decimal_value(received_quantity, QUANTITY),
            "accepted_quantity": decimal_value(accepted_quantity, QUANTITY),
            "rejected_quantity": decimal_value(rejected_quantity, QUANTITY),
            "inspected_at": utc_time(inspected_at) if inspected_at else row["inspected_at"],
            "rejection_reason": (rejection_reason or row["rejection_reason"])
            if decimal_value(rejected_quantity, QUANTITY) > 0
            else None,
        }
        self._update("receipt_lines", receipt_line_id, values)
        return self._finish({"receipt_line_id": receipt_line_id})

    @transactional_command
    def edit_draft_invoice_line(
        self, invoice_line_id: int, *, unit_price: Any, invoiced_quantity: Any | None = None
    ) -> dict[str, Any]:
        self._lock()
        line = self._row("invoice_lines", invoice_line_id)
        header = self._row("invoice_headers", line["invoice_id"])
        if header["status"] != "DRAFT" or header["document_type"] != "INVOICE":
            raise SourceValidationError("Only an original DRAFT invoice can be edited")
        quantity = (
            decimal_value(invoiced_quantity, QUANTITY)
            if invoiced_quantity is not None
            else line["invoiced_quantity"]
        )
        price = decimal_value(unit_price, PRICE)
        net = (quantity * price - line["line_discount_amount"]).quantize(
            CENT, rounding=ROUND_HALF_UP
        )
        self._update(
            "invoice_lines",
            invoice_line_id,
            {
                "invoiced_quantity": quantity,
                "unit_price": price,
                "net_amount": net,
                "gross_amount": net + line["tax_amount"] + line["allocated_freight_amount"],
            },
        )
        totals = self._rows(
            """SELECT SUM(net_amount) AS net_amount, SUM(tax_amount) AS tax_amount,
                 SUM(allocated_freight_amount) AS freight_amount, SUM(gross_amount) AS gross_amount
                 FROM p2p.invoice_lines WHERE invoice_id=%s""",
            (header["invoice_id"],),
        )[0]
        self._update("invoice_headers", header["invoice_id"], totals)
        return self._finish(
            {"invoice_id": header["invoice_id"], "invoice_line_id": invoice_line_id}
        )

    @transactional_command
    def post_invoice(self, invoice_id: int, at: str | datetime) -> dict[str, Any]:
        self._lock()
        header = self._row("invoice_headers", invoice_id)
        if header["status"] != "APPROVED":
            raise SourceValidationError("Invoice must be APPROVED before posting")
        self._update("invoice_headers", invoice_id, {"status": "POSTED", "posted_at": utc_time(at)})
        return self._finish({"invoice_id": invoice_id})

    @transactional_command
    def settle_payment(self, payment_id: int, at: str | datetime) -> dict[str, Any]:
        self._lock()
        header = self._row("payment_headers", payment_id)
        if header["status"] != "PENDING":
            raise SourceValidationError("Payment must be PENDING before settlement")
        self._update(
            "payment_headers", payment_id, {"status": "SETTLED", "settled_at": utc_time(at)}
        )
        return self._finish({"payment_id": payment_id})

    @transactional_command
    def allocate_payment(
        self, payment_id: int, invoice_id: int, amount: Any, reference: str, at: str | datetime
    ) -> dict[str, Any]:
        self._lock()
        payment = self._row("payment_headers", payment_id)
        invoice = self._row("invoice_headers", invoice_id)
        if payment["status"] != "SETTLED" or payment["payment_type"] != "DISBURSEMENT":
            raise SourceValidationError("Allocation requires a settled original disbursement")
        if invoice["status"] != "POSTED" or invoice["document_type"] != "INVOICE":
            raise SourceValidationError("Allocation requires a posted original invoice")
        row = self._insert(
            "invoice_payment_allocations",
            {
                "payment_id": payment_id,
                "invoice_id": invoice_id,
                "allocation_reference": reference,
                "allocated_at": utc_time(at),
                "allocated_amount": decimal_value(amount),
                "direction": 1,
                "reverses_allocation_id": None,
                "status": "POSTED",
                "created_at": utc_time(at),
                "updated_at": utc_time(at),
            },
        )
        return self._finish({"allocation_id": row["allocation_id"]})

    def _reverse_allocation(
        self, allocation_id: int, reference: str, at: datetime, payment_id: int | None = None
    ) -> int:
        original = self._row("invoice_payment_allocations", allocation_id)
        if original["direction"] != 1 or original["status"] != "POSTED":
            raise SourceValidationError("Only a positive posted allocation can be reversed")
        self._row("invoice_headers", original["invoice_id"])
        self._row("payment_headers", original["payment_id"])
        if self._rows(
            "SELECT allocation_id FROM p2p.invoice_payment_allocations WHERE reverses_allocation_id=%s",
            (allocation_id,),
        ):
            raise SourceValidationError("Allocation already has a reversal")
        row = self._insert(
            "invoice_payment_allocations",
            {
                "payment_id": payment_id or original["payment_id"],
                "invoice_id": original["invoice_id"],
                "allocation_reference": reference,
                "allocated_at": at,
                "allocated_amount": original["allocated_amount"],
                "direction": -1,
                "reverses_allocation_id": allocation_id,
                "status": "POSTED",
                "created_at": at,
                "updated_at": at,
            },
        )
        return row["allocation_id"]

    @transactional_command
    def reverse_allocation(
        self, allocation_id: int, reference: str, at: str | datetime
    ) -> dict[str, Any]:
        self._lock()
        reversal_id = self._reverse_allocation(allocation_id, reference, utc_time(at))
        return self._finish({"allocation_id": reversal_id})

    @transactional_command
    def reverse_invoice(
        self, invoice_id: int, reference: str, at: str | datetime
    ) -> dict[str, Any]:
        self._lock()
        at = utc_time(at)
        original = self._row("invoice_headers", invoice_id)
        if original["status"] != "POSTED" or original["document_type"] != "INVOICE":
            raise SourceValidationError("Only a posted original invoice can be fully reversed")
        if self._rows(
            "SELECT invoice_id FROM p2p.invoice_headers WHERE reverses_invoice_id=%s", (invoice_id,)
        ):
            raise SourceValidationError("Invoice already has a full reversal")
        active = self._rows(
            """SELECT a.allocation_id FROM p2p.invoice_payment_allocations a
            WHERE a.invoice_id=%s AND a.direction=1 AND a.status='POSTED'
              AND NOT EXISTS(SELECT 1 FROM p2p.invoice_payment_allocations r
                             WHERE r.reverses_allocation_id=a.allocation_id AND r.status='POSTED')
            ORDER BY a.allocation_id FOR UPDATE""",
            (invoice_id,),
        )
        offsets = [
            self._reverse_allocation(
                a["allocation_id"], f"{reference[:40]}-A{a['allocation_id']}", at
            )
            for a in active
        ]
        values = {
            k: v for k, v in original.items() if k not in {"invoice_id", "created_at", "updated_at"}
        }
        values.update(
            supplier_invoice_number=reference,
            invoice_date=self._business_date(original["business_unit_id"], at),
            document_type="REVERSAL",
            direction=-1,
            reverses_invoice_id=invoice_id,
            status="DRAFT",
            posted_at=None,
            created_at=at,
            updated_at=at,
        )
        reversal = self._insert("invoice_headers", values)
        lines = self._rows(
            "SELECT * FROM p2p.invoice_lines WHERE invoice_id=%s ORDER BY line_number FOR UPDATE",
            (invoice_id,),
        )
        for line in lines:
            values = {
                k: v
                for k, v in line.items()
                if k not in {"invoice_line_id", "created_at", "updated_at"}
            }
            values.update(
                invoice_id=reversal["invoice_id"],
                reverses_invoice_line_id=line["invoice_line_id"],
                created_at=at,
                updated_at=at,
            )
            self._insert("invoice_lines", values)
        self._update(
            "invoice_headers", reversal["invoice_id"], {"status": "POSTED", "posted_at": at}
        )
        return self._finish({"invoice_id": reversal["invoice_id"], "allocation_offsets": offsets})

    @transactional_command
    def reverse_payment(
        self, payment_id: int, reference: str, at: str | datetime
    ) -> dict[str, Any]:
        self._lock()
        at = utc_time(at)
        original = self._row("payment_headers", payment_id)
        if original["status"] != "SETTLED" or original["payment_type"] != "DISBURSEMENT":
            raise SourceValidationError("Only a settled original payment can be fully reversed")
        if self._rows(
            "SELECT payment_id FROM p2p.payment_headers WHERE reverses_payment_id=%s", (payment_id,)
        ):
            raise SourceValidationError("Payment already has a full reversal")
        values = {
            k: v for k, v in original.items() if k not in {"payment_id", "created_at", "updated_at"}
        }
        values.update(
            payment_reference=reference,
            payment_date=self._business_date(original["business_unit_id"], at),
            payment_type="REVERSAL",
            direction=-1,
            reverses_payment_id=payment_id,
            status="SETTLED",
            settled_at=at,
            created_at=at,
            updated_at=at,
        )
        reversal = self._insert("payment_headers", values)
        active = self._rows(
            """SELECT a.allocation_id FROM p2p.invoice_payment_allocations a
            WHERE a.payment_id=%s AND a.direction=1 AND a.status='POSTED'
              AND NOT EXISTS(SELECT 1 FROM p2p.invoice_payment_allocations r
                             WHERE r.reverses_allocation_id=a.allocation_id AND r.status='POSTED')
            ORDER BY a.allocation_id FOR UPDATE""",
            (payment_id,),
        )
        offsets = [
            self._reverse_allocation(
                a["allocation_id"],
                f"{reference[:40]}-A{a['allocation_id']}",
                at,
                reversal["payment_id"],
            )
            for a in active
        ]
        return self._finish({"payment_id": reversal["payment_id"], "allocation_offsets": offsets})

    @transactional_command
    def create_late_draft_invoice(
        self,
        purchase_order_line_id: int,
        reference: str,
        invoice_date: str | date,
        at: str | datetime,
    ) -> dict[str, Any]:
        self._lock()
        at = utc_time(at)
        business_date = (
            date.fromisoformat(invoice_date) if isinstance(invoice_date, str) else invoice_date
        )
        line = self._row("purchase_order_lines", purchase_order_line_id)
        po = self._row("purchase_order_headers", line["purchase_order_id"])
        if business_date >= self._business_date(po["business_unit_id"], at):
            raise SourceValidationError(
                "Late business fixture requires an invoice date before arrival"
            )
        if business_date < self._business_date(po["business_unit_id"], po["ordered_at"]):
            raise SourceValidationError("Invoice business date cannot precede its PO")
        amount = line["unit_price"].quantize(CENT, rounding=ROUND_HALF_UP)
        if amount <= 0:
            raise SourceValidationError("Late invoice fixture needs a positive-priced item")
        invoice = self._insert(
            "invoice_headers",
            {
                "business_unit_id": po["business_unit_id"],
                "supplier_id": po["supplier_id"],
                "supplier_invoice_number": reference,
                "invoice_date": business_date,
                "due_date": business_date + timedelta(days=po["agreed_payment_terms_days"]),
                "currency_code": po["currency_code"],
                "agreed_payment_terms_days": po["agreed_payment_terms_days"],
                "document_type": "INVOICE",
                "direction": 1,
                "reverses_invoice_id": None,
                "net_amount": amount,
                "tax_amount": Decimal("0.00"),
                "freight_amount": Decimal("0.00"),
                "gross_amount": amount,
                "posted_at": None,
                "status": "DRAFT",
                "created_at": at,
                "updated_at": at,
            },
        )
        created_line = self._insert(
            "invoice_lines",
            {
                "invoice_id": invoice["invoice_id"],
                "line_number": 1,
                "purchase_order_line_id": purchase_order_line_id,
                "item_id": line["item_id"],
                "reverses_invoice_line_id": None,
                "invoiced_quantity": Decimal("1.0000"),
                "unit_price": line["unit_price"],
                "line_discount_amount": Decimal("0.00"),
                "net_amount": amount,
                "tax_amount": Decimal("0.00"),
                "allocated_freight_amount": Decimal("0.00"),
                "gross_amount": amount,
                "created_at": at,
                "updated_at": at,
            },
        )
        return self._finish(
            {
                "invoice_id": invoice["invoice_id"],
                "invoice_line_id": created_line["invoice_line_id"],
            }
        )

    @transactional_command
    def create_draft_requisition_leaf(self, reference: str, at: str | datetime) -> dict[str, Any]:
        """Create a separately committed DELETE fixture, without real source loss."""
        self._lock()
        at = utc_time(at)
        employee = self._rows("""SELECT e.employee_id,e.department_id,d.business_unit_id,b.functional_currency_code
            FROM p2p.employees e JOIN p2p.departments d USING(department_id)
            JOIN p2p.business_units b USING(business_unit_id)
            WHERE e.status='ACTIVE' ORDER BY e.employee_id LIMIT 1""")[0]
        item = self._rows(
            "SELECT item_id FROM p2p.items WHERE status='ACTIVE' ORDER BY item_id LIMIT 1"
        )[0]
        requisition = self._insert(
            "requisition_headers",
            {
                "business_unit_id": employee["business_unit_id"],
                "requisition_number": "CDC-DELETE-"
                + reference[:10]
                + "-"
                + content_hash(reference)[:17],
                "requester_employee_id": employee["employee_id"],
                "requested_at": at,
                "currency_code": employee["functional_currency_code"],
                "approved_at": None,
                "approver_employee_id": None,
                "status": "DRAFT",
                "created_at": at,
                "updated_at": at,
            },
        )
        line = self._insert(
            "requisition_lines",
            {
                "requisition_id": requisition["requisition_id"],
                "line_number": 1,
                "item_id": item["item_id"],
                "charge_department_id": employee["department_id"],
                "requested_quantity": Decimal("1.0000"),
                "estimated_unit_price": Decimal("10.000000"),
                "required_by_date": at.date() + timedelta(days=30),
                "status": "OPEN",
                "created_at": at,
                "updated_at": at,
            },
        )
        return self._finish(
            {
                "requisition_id": requisition["requisition_id"],
                "requisition_line_id": line["requisition_line_id"],
            }
        )

    @transactional_command
    def delete_draft_requisition_leaf(self, requisition_line_id: int) -> dict[str, Any]:
        self._lock()
        line = self._row("requisition_lines", requisition_line_id)
        parent = self._row("requisition_headers", line["requisition_id"])
        if parent["status"] != "DRAFT" or not parent["requisition_number"].startswith(
            "CDC-DELETE-"
        ):
            raise SourceValidationError("DELETE is restricted to the designated draft fixture")
        if self._rows(
            "SELECT 1 FROM p2p.purchase_order_lines WHERE requisition_line_id=%s LIMIT 1",
            (requisition_line_id,),
        ):
            raise SourceValidationError("Referenced requisition line cannot be deleted")
        deleted = self._rows(
            "DELETE FROM p2p.requisition_lines WHERE requisition_line_id=%s RETURNING *",
            (requisition_line_id,),
        )[0]
        self.mutations.append(
            Mutation("requisition_lines", requisition_line_id, "D", content_hash(deleted), None)
        )
        return self._finish({"deleted_requisition_line_id": requisition_line_id})

    def mutation_dicts(self) -> list[dict[str, Any]]:
        return [asdict(event) for event in self.mutations]
