"""Source-side control totals and scenario evidence, independent of Athena SQL."""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from itertools import groupby

from .context import Context, money


def validate_source_shape(ctx: Context) -> None:
    store = ctx.store
    for table, definition in store.contract["tables"].items():
        observed = store.query(f'SELECT count(*) FROM "{table}"').fetchone()[0]
        if observed != ctx.counts[table]:
            raise ValueError(f"{table}: expected {ctx.counts[table]}, generated {observed}")
        for column, target in definition["foreign_keys"].items():
            parent, pk = target.split(".")
            missing = store.query(
                f'SELECT count(*) FROM "{table}" c LEFT JOIN "{parent}" p ON c."{column}"=p."{pk}" '
                f'WHERE c."{column}" IS NOT NULL AND p."{pk}" IS NULL'
            ).fetchone()[0]
            if missing:
                raise ValueError(f"{table}.{column}: {missing} missing references")
        for columns in definition["unique_constraints"]:
            names = ", ".join(f'"{column}"' for column in columns)
            not_null = " AND ".join(f'"{column}" IS NOT NULL' for column in columns)
            duplicate = store.query(
                f'SELECT 1 FROM "{table}" WHERE {not_null} GROUP BY {names} HAVING count(*)>1 LIMIT 1'
            ).fetchone()
            if duplicate:
                raise ValueError(f"{table}: duplicate unique key {columns}")
        for row in store.query(f'SELECT * FROM "{table}"'):
            created, updated = (
                datetime.fromisoformat(row["created_at"]),
                datetime.fromisoformat(row["updated_at"]),
            )
            if not created <= updated < ctx.as_of + timedelta(days=1):
                raise ValueError(f"{table}: invalid created/updated times")
            for column in definition["columns"]:
                value = row[column["name"]]
                if value is not None and column["type"].startswith("NUMERIC"):
                    if not Decimal(value).is_finite():
                        raise ValueError(f"{table}: nonfinite {column['name']}")
                if value is not None and column["type"] == "TIMESTAMPTZ":
                    if datetime.fromisoformat(value) >= ctx.as_of + timedelta(days=1):
                        raise ValueError(f"{table}: future event timestamp")


def build_controls(ctx: Context) -> dict:
    store = ctx.store
    metrics = {
        currency: {
            "eligible_po_net_amount": Decimal(0),
            "original_invoice_gross_amount": Decimal(0),
            "posted_invoice_gross_signed": Decimal(0),
            "settled_payment_amount_signed": Decimal(0),
            "posted_allocation_amount_signed": Decimal(0),
            "outstanding_invoice_amount": Decimal(0),
            "unapplied_cash_amount": Decimal(0),
        }
        for currency in ctx.currencies
    }
    for row in store.query(
        "SELECT l.line_net_amount, h.currency_code FROM purchase_order_lines l "
        "JOIN purchase_order_headers h USING(purchase_order_id) "
        "WHERE h.status IN ('APPROVED','OPEN','CLOSED') AND l.status<>'CANCELLED'"
    ):
        metrics[row["currency_code"]]["eligible_po_net_amount"] += Decimal(row["line_net_amount"])
    for row in store.query("SELECT * FROM invoice_headers ORDER BY invoice_id"):
        line_totals = {
            field: Decimal(0)
            for field in ("net_amount", "tax_amount", "allocated_freight_amount", "gross_amount")
        }
        for line in store.query(
            "SELECT * FROM invoice_lines WHERE invoice_id=? ORDER BY line_number",
            (row["invoice_id"],),
        ):
            for field in line_totals:
                line_totals[field] += Decimal(line[field])
            if money(
                Decimal(line["invoiced_quantity"]) * Decimal(line["unit_price"])
                - Decimal(line["line_discount_amount"])
            ) != Decimal(line["net_amount"]):
                raise ValueError("Invoice line decimal arithmetic failed")
        for header_field, line_field in (
            ("net_amount", "net_amount"),
            ("tax_amount", "tax_amount"),
            ("freight_amount", "allocated_freight_amount"),
            ("gross_amount", "gross_amount"),
        ):
            if Decimal(row[header_field]) != line_totals[line_field]:
                raise ValueError(f"Invoice {row['invoice_id']} header/line {header_field} mismatch")
        if row["direction"] == 1:
            metrics[row["currency_code"]]["original_invoice_gross_amount"] += Decimal(
                row["gross_amount"]
            )
        if row["status"] == "POSTED":
            metrics[row["currency_code"]]["posted_invoice_gross_signed"] += row[
                "direction"
            ] * Decimal(row["gross_amount"])
    for row in store.query("SELECT * FROM payment_headers WHERE status='SETTLED'"):
        metrics[row["currency_code"]]["settled_payment_amount_signed"] += row[
            "direction"
        ] * Decimal(row["payment_amount"])
    for row in store.query(
        "SELECT a.*, h.currency_code FROM invoice_payment_allocations a JOIN invoice_headers h USING(invoice_id) WHERE a.status='POSTED'"
    ):
        metrics[row["currency_code"]]["posted_allocation_amount_signed"] += row[
            "direction"
        ] * Decimal(row["allocated_amount"])
    partial_ids, unpaid_ids, fully_paid_ids = [], [], []
    roots = store.query(
        "SELECT *, coalesce(reverses_invoice_id, invoice_id) AS root_id FROM invoice_headers ORDER BY root_id, invoice_id"
    )
    for root_id, rows in groupby(roots, lambda row: row["root_id"]):
        members = list(rows)  # At most original + one full reversal under the contract.
        original = store.get("invoice_headers", root_id)
        net = sum(
            (
                row["direction"] * Decimal(row["gross_amount"])
                for row in members
                if row["status"] == "POSTED"
            ),
            Decimal(0),
        )
        allocated = Decimal(0)
        for member in members:
            allocated += sum(
                (
                    row["direction"] * Decimal(row["allocated_amount"])
                    for row in store.query(
                        "SELECT * FROM invoice_payment_allocations WHERE invoice_id=? AND status='POSTED'",
                        (member["invoice_id"],),
                    )
                ),
                Decimal(0),
            )
        outstanding = net - allocated
        if allocated < 0 or outstanding < 0:
            raise ValueError(f"Invoice {root_id}: negative net allocation or over-allocation")
        metrics[original["currency_code"]]["outstanding_invoice_amount"] += outstanding
        if net > 0:
            if allocated == 0:
                unpaid_ids.append(root_id)
            elif outstanding == 0:
                fully_paid_ids.append(root_id)
            else:
                partial_ids.append(root_id)
    unapplied_ids = []
    roots = store.query(
        "SELECT *, coalesce(reverses_payment_id, payment_id) AS root_id FROM payment_headers ORDER BY root_id, payment_id"
    )
    for root_id, rows in groupby(roots, lambda row: row["root_id"]):
        members = list(rows)
        original = store.get("payment_headers", root_id)
        cash = sum(
            (
                row["direction"] * Decimal(row["payment_amount"])
                for row in members
                if row["status"] == "SETTLED"
            ),
            Decimal(0),
        )
        allocated = Decimal(0)
        for member in members:
            allocated += sum(
                (
                    row["direction"] * Decimal(row["allocated_amount"])
                    for row in store.query(
                        "SELECT * FROM invoice_payment_allocations WHERE payment_id=? AND status='POSTED'",
                        (member["payment_id"],),
                    )
                ),
                Decimal(0),
            )
        unapplied = cash - allocated
        if allocated < 0 or unapplied < 0:
            raise ValueError(f"Payment {root_id}: negative net allocation or over-allocation")
        metrics[original["currency_code"]]["unapplied_cash_amount"] += unapplied
        if unapplied > 0:
            unapplied_ids.append(root_id)
    for currency, values in metrics.items():
        if (
            values["posted_invoice_gross_signed"] - values["posted_allocation_amount_signed"]
            != values["outstanding_invoice_amount"]
        ):
            raise ValueError(f"{currency}: liability control mismatch")
        if (
            values["settled_payment_amount_signed"] - values["posted_allocation_amount_signed"]
            != values["unapplied_cash_amount"]
        ):
            raise ValueError(f"{currency}: cash control mismatch")
    ctx.scenarios["partial_payment_invoice_ids"] = partial_ids
    ctx.scenarios["unpaid_posted_invoice_ids"] = unpaid_ids
    ctx.scenarios["fully_paid_invoice_ids"] = fully_paid_ids
    ctx.scenarios["unapplied_cash_payment_ids"] = unapplied_ids
    split_pos = [
        row[0]
        for row in store.query(
            "SELECT p.purchase_order_id FROM invoice_lines l JOIN purchase_order_lines p USING(purchase_order_line_id) "
            "JOIN invoice_headers h USING(invoice_id) WHERE h.direction=1 "
            "GROUP BY p.purchase_order_id HAVING count(DISTINCT l.invoice_id)>1 ORDER BY p.purchase_order_id"
        )
    ]
    ctx.scenarios["po_ids_with_multiple_original_invoices"] = split_pos
    return {
        "by_currency": {
            currency: {name: str(money(value)) for name, value in values.items()}
            for currency, values in metrics.items()
        },
        "definitions": {
            "posted_invoice_gross_signed": "SUM(direction * gross_amount) for POSTED invoice and full-reversal documents",
            "settled_payment_amount_signed": "SUM(direction * payment_amount) for SETTLED payment and full-reversal documents",
            "posted_allocation_amount_signed": "SUM(direction * allocated_amount) for POSTED allocation and allocation-reversal rows",
            "outstanding_invoice_amount": "Posted signed liability minus posted signed allocations, grouped by original invoice root",
            "unapplied_cash_amount": "Settled signed cash minus posted signed allocations, grouped by original payment root",
        },
        "scenario_counts": {name: len(identifiers) for name, identifiers in ctx.scenarios.items()},
    }
