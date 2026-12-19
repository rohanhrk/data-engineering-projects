"""Requisitions, orders and physical receipt scenarios with exact row counts."""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

from .context import PRICE, Context, distribute, money, quantity, stamp, when


def generate_requisitions_and_orders(ctx: Context) -> None:
    store, counts = ctx.store, ctx.counts
    line_id = 0
    draft_req_ids = []
    for identifier in range(1, counts["requisition_headers"] + 1):
        bu, _, currency = ctx.scope(identifier)
        requested = ctx.order_time(identifier) - timedelta(days=3)
        status = (
            "APPROVED"
            if identifier <= counts["purchase_order_headers"]
            else ("DRAFT", "SUBMITTED", "APPROVED", "REJECTED", "CANCELLED")[identifier % 5]
        )
        approved = requested + timedelta(days=1) if status == "APPROVED" else None
        if status == "DRAFT":
            draft_req_ids.append(identifier)
        store.add(
            "requisition_headers",
            {
                "requisition_id": identifier,
                "business_unit_id": bu,
                "requisition_number": f"REQ{identifier:010}",
                "requester_employee_id": ctx.pick(ctx.employees_by_bu, bu, "requester", identifier),
                "requested_at": requested,
                "currency_code": currency,
                "approved_at": approved,
                "approver_employee_id": ctx.pick(ctx.employees_by_bu, bu, "approver", identifier)
                if approved
                else None,
                "status": status,
                **stamp(requested, approved),
            },
        )
        for number in range(
            1,
            distribute(counts["requisition_lines"], counts["requisition_headers"], identifier) + 1,
        ):
            line_id += 1
            rng = ctx.rng("requisition-line", line_id)
            popular_limit = min(20, counts["items"])
            item = 1 + rng.randrange(popular_limit if line_id % 5 == 0 else counts["items"])
            store.add(
                "requisition_lines",
                {
                    "requisition_line_id": line_id,
                    "requisition_id": identifier,
                    "line_number": number,
                    "item_id": item,
                    "charge_department_id": ctx.pick(
                        ctx.departments_by_bu, bu, "charge-department", line_id
                    ),
                    "requested_quantity": quantity(rng.randrange(10, 151)),
                    "estimated_unit_price": (Decimal(rng.randrange(100, 100_001)) / 100).quantize(
                        PRICE
                    ),
                    "required_by_date": (requested + timedelta(days=24)).date(),
                    "status": "SOURCED"
                    if identifier <= counts["purchase_order_headers"]
                    else ("CANCELLED" if status in {"CANCELLED", "REJECTED"} else "OPEN"),
                    **stamp(requested, approved),
                },
            )
    ctx.scenarios["unreferenced_draft_requisition_ids"] = draft_req_ids
    line_id = 0
    cancelled = []
    modified_promises = []
    for identifier in range(1, counts["purchase_order_headers"] + 1):
        bu, supplier, currency = ctx.scope(identifier)
        ordered = ctx.order_time(identifier)
        status = (
            "OPEN"
            if identifier <= ctx.active_pos
            else ("DRAFT" if identifier <= ctx.active_pos + ctx.draft_pos else "CANCELLED")
        )
        approved = ordered + timedelta(hours=3) if status != "DRAFT" else None
        if status == "CANCELLED":
            cancelled.append(identifier)
        store.add(
            "purchase_order_headers",
            {
                "purchase_order_id": identifier,
                "business_unit_id": bu,
                "supplier_id": supplier,
                "buyer_employee_id": ctx.pick(ctx.employees_by_bu, bu, "buyer", identifier),
                "po_number": f"PO{identifier:010}",
                "currency_code": currency,
                "ordered_at": ordered,
                "approved_at": approved,
                "agreed_payment_terms_days": ctx.terms(supplier),
                "status": status,
                **stamp(ordered, approved),
            },
        )
        warehouse = ctx.pick(ctx.warehouses_by_bu, bu, "po-warehouse", identifier)
        requisition_lines = [
            dict(row)
            for row in store.query(
                "SELECT * FROM requisition_lines WHERE requisition_id=? ORDER BY line_number",
                (identifier,),
            )
        ]
        for number in range(
            1,
            distribute(counts["purchase_order_lines"], counts["purchase_order_headers"], identifier)
            + 1,
        ):
            line_id += 1
            requested_line = requisition_lines[(number - 1) % len(requisition_lines)]
            qty = Decimal(requested_line["requested_quantity"])
            price = Decimal(requested_line["estimated_unit_price"])
            discount = money(qty * price * Decimal("0.03")) if line_id % 10 == 0 else money(0)
            original_promise = (
                (ordered + timedelta(days=14 + identifier % 14)).date()
                if status != "DRAFT"
                else None
            )
            promise = (
                original_promise + timedelta(days=5)
                if original_promise and line_id % 20 == 0
                else original_promise
            )
            if promise != original_promise:
                modified_promises.append(line_id)
            store.add(
                "purchase_order_lines",
                {
                    "purchase_order_line_id": line_id,
                    "purchase_order_id": identifier,
                    "line_number": number,
                    "requisition_line_id": requested_line["requisition_line_id"]
                    if number <= len(requisition_lines)
                    else None,
                    "item_id": requested_line["item_id"],
                    "charge_department_id": requested_line["charge_department_id"],
                    "warehouse_id": warehouse,
                    "ordered_quantity": quantity(qty),
                    "unit_price": price.quantize(PRICE),
                    "line_discount_amount": discount,
                    "line_net_amount": money(qty * price - discount),
                    "original_promised_date": original_promise,
                    "promised_delivery_date": promise,
                    "status": "CANCELLED" if status == "CANCELLED" else "OPEN",
                    **stamp(
                        ordered,
                        ordered + timedelta(days=2) if promise != original_promise else approved,
                    ),
                },
            )
    ctx.scenarios["cancelled_purchase_order_ids"] = cancelled
    ctx.scenarios["modified_promise_po_line_ids"] = modified_promises
    store.query(
        "CREATE INDEX ix_po_scope ON purchase_order_headers(business_unit_id, supplier_id, currency_code, purchase_order_id)"
    )


def generate_receipts(ctx: Context) -> None:
    store, counts = ctx.store, ctx.counts
    store.query(
        "CREATE TABLE receipt_plan(receipt_id INTEGER, line_number INTEGER, po_line_id INTEGER, occurrence INTEGER)"
    )
    store.query("CREATE INDEX ix_receipt_plan_header ON receipt_plan(receipt_id)")
    store.query("CREATE INDEX ix_receipt_plan_line ON receipt_plan(po_line_id)")
    for identifier in range(1, counts["receipt_headers"] + 1):
        po = 1 + (identifier - 1) % ctx.active_pos
        occurrence = (identifier - 1) // ctx.active_pos
        po_lines = [
            row[0]
            for row in store.query(
                "SELECT purchase_order_line_id FROM purchase_order_lines WHERE purchase_order_id=? ORDER BY line_number",
                (po,),
            )
        ]
        nlines = distribute(counts["receipt_lines"], counts["receipt_headers"], identifier)
        if nlines > len(po_lines):
            raise ValueError(
                "Receipt line count exceeds available distinct lines for its PO; adjust counts"
            )
        for number in range(1, nlines + 1):
            po_line = po_lines[(number - 1 + occurrence * nlines) % len(po_lines)]
            store.query(
                "INSERT INTO receipt_plan VALUES (?, ?, ?, ?)",
                (identifier, number, po_line, occurrence),
            )
    store.query(
        "CREATE TABLE receipt_targets(po_line_id INTEGER PRIMARY KEY, uses INTEGER, partial INTEGER, rejected INTEGER, pending INTEGER)"
    )
    eligible_count = store.query(
        "SELECT count(*) FROM purchase_order_lines WHERE purchase_order_id<=?", (ctx.active_pos,)
    ).fetchone()[0]
    target_partial = int(Decimal(ctx.options["partial_receipt_fraction"]) * eligible_count)
    target_rejected = int(Decimal(ctx.options["rejected_receipt_fraction"]) * eligible_count)
    target_pending = int(Decimal(ctx.options["pending_inspection_fraction"]) * eligible_count)
    receiving_count = store.query("SELECT count(DISTINCT po_line_id) FROM receipt_plan").fetchone()[
        0
    ]
    if max(target_partial, target_rejected, target_pending) > receiving_count:
        raise ValueError("Receipt scenarios exceed the number of receiving PO lines")
    scenario_ids = {
        "partial_receipt_po_line_ids": [],
        "rejected_receipt_po_line_ids": [],
        "pending_inspection_po_line_ids": [],
    }
    for index, row in enumerate(
        store.query(
            "SELECT po_line_id, count(*) AS uses FROM receipt_plan GROUP BY po_line_id ORDER BY po_line_id"
        )
    ):
        partial = index < target_partial
        rejected = receiving_count - target_rejected <= index
        pending = target_partial <= index < target_partial + target_pending
        store.query(
            "INSERT INTO receipt_targets VALUES (?, ?, ?, ?, ?)",
            (row[0], row[1], partial, rejected, pending),
        )
        for name, enabled in zip(scenario_ids, (partial, rejected, pending), strict=True):
            if enabled:
                scenario_ids[name].append(row[0])
    ctx.scenarios.update(scenario_ids)
    line_id = 0
    for identifier in range(1, counts["receipt_headers"] + 1):
        po_id = 1 + (identifier - 1) % ctx.active_pos
        occurrence = (identifier - 1) // ctx.active_pos
        header = store.get("purchase_order_headers", po_id)
        received = when(header["ordered_at"]) + timedelta(days=12 + po_id % 20 + 5 * occurrence)
        lines = []
        for plan in store.query(
            "SELECT * FROM receipt_plan WHERE receipt_id=? ORDER BY line_number", (identifier,)
        ):
            source = store.get("purchase_order_lines", plan["po_line_id"])
            target = store.query(
                "SELECT * FROM receipt_targets WHERE po_line_id=?", (plan["po_line_id"],)
            ).fetchone()
            total = quantity(
                Decimal(source["ordered_quantity"]) * (Decimal("0.6") if target["partial"] else 1)
            )
            # Last occurrence takes the exact four-decimal remainder.
            ordinal = store.query(
                "SELECT count(*) FROM receipt_plan WHERE po_line_id=? AND receipt_id<?",
                (plan["po_line_id"], identifier),
            ).fetchone()[0]
            amount = quantity(total / target["uses"])
            if ordinal == target["uses"] - 1:
                amount = total - amount * (target["uses"] - 1)
            rejected = quantity(amount * Decimal("0.10")) if target["rejected"] else quantity(0)
            pending = quantity(amount * Decimal("0.25")) if target["pending"] else quantity(0)
            line_id += 1
            lines.append(
                {
                    "receipt_line_id": line_id,
                    "receipt_id": identifier,
                    "purchase_order_line_id": plan["po_line_id"],
                    "line_number": plan["line_number"],
                    "received_quantity": amount,
                    "accepted_quantity": amount - rejected - pending,
                    "rejected_quantity": rejected,
                    "inspected_at": received + timedelta(hours=4) if not pending else None,
                    "rejection_reason": "SYNTHETIC: failed visual inspection" if rejected else None,
                    **stamp(received, received + timedelta(hours=4) if not pending else None),
                }
            )
        inspected = all(line["inspected_at"] is not None for line in lines)
        store.add(
            "receipt_headers",
            {
                "receipt_id": identifier,
                "business_unit_id": header["business_unit_id"],
                "supplier_id": header["supplier_id"],
                "warehouse_id": store.get(
                    "purchase_order_lines", lines[0]["purchase_order_line_id"]
                )["warehouse_id"],
                "receipt_number": f"RCPT{identifier:010}",
                "received_at": received,
                "status": "INSPECTED" if inspected else "RECEIVED",
                **stamp(received, received + timedelta(hours=4) if inspected else None),
            },
        )
        for line in lines:
            store.add("receipt_lines", line)
