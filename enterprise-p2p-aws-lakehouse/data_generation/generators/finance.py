"""Exact-decimal invoices, payments, allocation caps and explicit reversals."""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

from .context import PRICE, Context, distribute, money, quantity, stamp, when


def _invoice_plan(ctx: Context, normal_count: int) -> None:
    store = ctx.store
    store.query(
        "CREATE TABLE invoice_plan(invoice_id INTEGER, line_number INTEGER, po_line_id INTEGER)"
    )
    store.query("CREATE INDEX ix_invoice_plan_invoice ON invoice_plan(invoice_id)")
    store.query("CREATE INDEX ix_invoice_plan_line ON invoice_plan(po_line_id)")
    split_pool = max(1, int(Decimal(ctx.options["split_po_fraction"]) * ctx.active_pos))
    multi_po_ids = []
    for identifier in range(1, normal_count + 1):
        po_id = (
            identifier
            if identifier <= ctx.active_pos
            else 1 + (identifier - ctx.active_pos - 1) % split_pool
        )
        header = store.get("purchase_order_headers", po_id)
        primary_lines = [
            row[0]
            for row in store.query(
                "SELECT purchase_order_line_id FROM purchase_order_lines WHERE purchase_order_id=? ORDER BY line_number",
                (po_id,),
            )
        ]
        selected = primary_lines[:2]
        if identifier % 10 == 0:
            alternate = store.query(
                "SELECT purchase_order_id FROM purchase_order_headers WHERE business_unit_id=? AND supplier_id=? "
                "AND currency_code=? AND purchase_order_id<=? AND purchase_order_id<>? ORDER BY purchase_order_id LIMIT 1",
                (
                    header["business_unit_id"],
                    header["supplier_id"],
                    header["currency_code"],
                    ctx.active_pos,
                    po_id,
                ),
            ).fetchone()
            if alternate:
                selected[1] = store.query(
                    "SELECT purchase_order_line_id FROM purchase_order_lines WHERE purchase_order_id=? ORDER BY line_number LIMIT 1",
                    (alternate[0],),
                ).fetchone()[0]
                multi_po_ids.append(identifier)
        for number, po_line in enumerate(selected, 1):
            store.query("INSERT INTO invoice_plan VALUES (?, ?, ?)", (identifier, number, po_line))
    store.query(
        "CREATE TABLE invoice_line_usage AS SELECT po_line_id, count(*) AS uses FROM invoice_plan GROUP BY po_line_id"
    )
    store.query("CREATE UNIQUE INDEX ix_invoice_line_usage ON invoice_line_usage(po_line_id)")
    ctx.scenarios["multi_po_invoice_ids"] = multi_po_ids


def generate_invoices(ctx: Context) -> None:
    store = ctx.store
    duplicate_pairs = ctx.options["duplicate_invoice_pairs"]
    reversal_count = ctx.options["invoice_reversals"]
    original_count = ctx.counts["invoice_headers"] - reversal_count
    normal_count = original_count - duplicate_pairs
    _invoice_plan(ctx, normal_count)
    line_id = 0
    late_ids = []
    forced_posted = duplicate_pairs + reversal_count + 32
    for identifier in range(1, normal_count + 1):
        lines = []
        headers = []
        for plan in store.query(
            "SELECT * FROM invoice_plan WHERE invoice_id=? ORDER BY line_number", (identifier,)
        ):
            source = store.get("purchase_order_lines", plan["po_line_id"])
            headers.append(store.get("purchase_order_headers", source["purchase_order_id"]))
            uses = store.query(
                "SELECT uses FROM invoice_line_usage WHERE po_line_id=?", (plan["po_line_id"],)
            ).fetchone()[0]
            ordinal = store.query(
                "SELECT count(*) FROM invoice_plan WHERE po_line_id=? AND invoice_id<?",
                (plan["po_line_id"], identifier),
            ).fetchone()[0]
            total = Decimal(source["ordered_quantity"])
            qty = quantity(total / uses)
            if ordinal == uses - 1:
                qty = total - qty * (uses - 1)
            price = Decimal(source["unit_price"])
            discount = money(Decimal(source["line_discount_amount"]) * qty / total)
            net = money(qty * price - discount)
            tax_rate = {"INR": Decimal("0.18"), "USD": Decimal("0.05"), "EUR": Decimal("0.20")}[
                headers[-1]["currency_code"]
            ]
            line_id += 1
            lines.append(
                {
                    "invoice_line_id": line_id,
                    "invoice_id": identifier,
                    "line_number": plan["line_number"],
                    "purchase_order_line_id": plan["po_line_id"],
                    "item_id": source["item_id"],
                    "reverses_invoice_line_id": None,
                    "invoiced_quantity": qty,
                    "unit_price": price.quantize(PRICE),
                    "line_discount_amount": discount,
                    "net_amount": net,
                    "tax_amount": money(net * tax_rate),
                }
            )
        scope = headers[0]
        invoice_time = max(when(header["ordered_at"]) for header in headers) + timedelta(days=32)
        created = invoice_time + timedelta(hours=1)
        if identifier > normal_count - ctx.options["late_invoice_documents"]:
            created = ctx.as_of - timedelta(days=14) + timedelta(hours=10)
            late_ids.append(identifier)
        status = (
            "POSTED"
            if identifier <= forced_posted
            else {0: "DRAFT", 1: "ON_HOLD", 2: "APPROVED", 3: "VOID", 4: "VALIDATED"}.get(
                identifier % 40, "POSTED"
            )
        )
        posted = created + timedelta(days=1) if status == "POSTED" else None
        freight = money(Decimal(identifier % 7) * Decimal("1.25"))
        net_total = sum((line["net_amount"] for line in lines), Decimal(0))
        used_freight = Decimal(0)
        for index, line in enumerate(lines):
            allocated = (
                freight - used_freight
                if index == len(lines) - 1
                else money(freight * line["net_amount"] / net_total)
            )
            used_freight += allocated
            line["allocated_freight_amount"] = allocated
            line["gross_amount"] = line["net_amount"] + line["tax_amount"] + allocated
            line.update(stamp(created, posted))
        tax_total = sum((line["tax_amount"] for line in lines), Decimal(0))
        store.add(
            "invoice_headers",
            {
                "invoice_id": identifier,
                "business_unit_id": scope["business_unit_id"],
                "supplier_id": scope["supplier_id"],
                "supplier_invoice_number": f"SINV-{identifier:010}",
                "invoice_date": invoice_time.date(),
                "due_date": (
                    invoice_time + timedelta(days=scope["agreed_payment_terms_days"])
                ).date(),
                "currency_code": scope["currency_code"],
                "agreed_payment_terms_days": scope["agreed_payment_terms_days"],
                "document_type": "INVOICE",
                "direction": 1,
                "reverses_invoice_id": None,
                "net_amount": net_total,
                "tax_amount": tax_total,
                "freight_amount": freight,
                "gross_amount": net_total + tax_total + freight,
                "posted_at": posted,
                "status": status,
                **stamp(created, posted),
            },
        )
        for line in lines:
            store.add("invoice_lines", line)
    duplicates = []
    for pair in range(1, duplicate_pairs + 1):
        identifier = normal_count + pair
        original = store.get("invoice_headers", pair)
        clone = dict(original)
        clone.update(
            invoice_id=identifier,
            **stamp(
                when(original["created_at"]) + timedelta(hours=2),
                when(original["updated_at"]) + timedelta(hours=2),
            ),
        )
        clone["posted_at"] = when(original["posted_at"]) + timedelta(hours=2)
        store.add("invoice_headers", clone)
        for source in store.query(
            "SELECT * FROM invoice_lines WHERE invoice_id=? ORDER BY line_number", (pair,)
        ):
            line_id += 1
            line = dict(source)
            line.update(
                invoice_line_id=line_id,
                invoice_id=identifier,
                **stamp(clone["created_at"], clone["posted_at"]),
            )
            store.add("invoice_lines", line)
        duplicates.append([pair, identifier])
    reversals = []
    for offset in range(1, reversal_count + 1):
        original_id = duplicate_pairs + offset
        identifier = original_count + offset
        original = store.get("invoice_headers", original_id)
        created = ctx.as_of - timedelta(days=3) + timedelta(hours=9)
        posted = created + timedelta(hours=1)
        header = dict(original)
        header.update(
            {
                "invoice_id": identifier,
                "supplier_invoice_number": f"REV-{identifier:010}",
                "invoice_date": created.date(),
                "document_type": "REVERSAL",
                "direction": -1,
                "reverses_invoice_id": original_id,
                "posted_at": posted,
                "status": "POSTED",
                **stamp(created, posted),
            }
        )
        store.add("invoice_headers", header)
        for source in store.query(
            "SELECT * FROM invoice_lines WHERE invoice_id=? ORDER BY line_number", (original_id,)
        ):
            line_id += 1
            line = dict(source)
            line.update(
                invoice_line_id=line_id,
                invoice_id=identifier,
                reverses_invoice_line_id=source["invoice_line_id"],
                **stamp(created, posted),
            )
            store.add("invoice_lines", line)
        reversals.append({"original_invoice_id": original_id, "reversal_invoice_id": identifier})
    ctx.scenarios["duplicate_invoice_pairs"] = duplicates
    ctx.scenarios["invoice_reversals"] = reversals
    ctx.scenarios["late_business_date_invoice_ids"] = late_ids


def _allocate_payment_group_counts(groups: list[dict], total_payments: int) -> None:
    capacity = sum(group["segments"] - 1 for group in groups)
    remaining = total_payments - len(groups)
    if remaining < 0 or remaining > capacity:
        raise ValueError(
            "Settled-payment count must lie between allocation scopes and positive allocation rows"
        )
    allocated = 0
    for group in groups:
        numerator = remaining * (group["segments"] - 1)
        additional, remainder = divmod(numerator, capacity) if capacity else (0, 0)
        group["payments"] = 1 + additional
        group["remainder"] = remainder
        allocated += additional
    for group in sorted(
        groups,
        key=lambda group: (
            -group["remainder"],
            group["business_unit_id"],
            group["supplier_id"],
            group["currency_code"],
        ),
    )[: remaining - allocated]:
        group["payments"] += 1


def generate_payments(ctx: Context) -> None:
    store, counts, options = ctx.store, ctx.counts, ctx.options
    negative_allocations = options["payment_reversals"] + options["allocation_deallocations"]
    positive_allocations = counts["invoice_payment_allocations"] - negative_allocations
    selected_invoices = positive_allocations - options["split_allocation_invoices"]
    if selected_invoices < 1:
        raise ValueError("Allocation scenarios leave no positive invoice balances")
    eligibility = (
        "SELECT h.* FROM invoice_headers h WHERE h.status='POSTED' AND h.direction=1 "
        "AND NOT EXISTS (SELECT 1 FROM invoice_headers r WHERE r.reverses_invoice_id=h.invoice_id) "
        "ORDER BY h.invoice_id"
    )
    eligible_count = store.query(f"SELECT count(*) FROM ({eligibility})").fetchone()[0]
    if selected_invoices > eligible_count:
        raise ValueError(
            f"Need {selected_invoices} payable originals but only {eligible_count} are eligible; adjust counts/scenarios"
        )
    partial_target = min(
        selected_invoices, int(Decimal(options["partial_payment_fraction"]) * eligible_count)
    )
    store.query(
        "CREATE TABLE allocation_plan(plan_id INTEGER PRIMARY KEY, invoice_id INTEGER, amount TEXT, business_unit_id INTEGER, supplier_id INTEGER, currency_code TEXT)"
    )
    store.query(
        "CREATE INDEX ix_allocation_plan_scope ON allocation_plan(business_unit_id, supplier_id, currency_code, plan_id)"
    )
    plan_id = 0
    for index, row in enumerate(store.query(f"{eligibility} LIMIT ?", (selected_invoices,))):
        total = money(
            Decimal(row["gross_amount"]) * (Decimal("0.5") if index < partial_target else 1)
        )
        pieces = 2 if index < options["split_allocation_invoices"] else 1
        first = money(total / pieces)
        for part in range(pieces):
            amount = total - first if pieces == 2 and part == 1 else first
            if amount <= 0:
                raise ValueError("Invoice amount too small for requested allocation splits")
            plan_id += 1
            store.query(
                "INSERT INTO allocation_plan VALUES (?, ?, ?, ?, ?, ?)",
                (
                    plan_id,
                    row["invoice_id"],
                    str(amount),
                    row["business_unit_id"],
                    row["supplier_id"],
                    row["currency_code"],
                ),
            )
    groups = [
        dict(row)
        for row in store.query(
            "SELECT business_unit_id, supplier_id, currency_code, count(*) AS segments FROM allocation_plan "
            "GROUP BY business_unit_id, supplier_id, currency_code ORDER BY business_unit_id, supplier_id, currency_code"
        )
    ]
    original_payments = counts["payment_headers"] - options["payment_reversals"]
    settled_payments = original_payments - options["nonsettled_payments"]
    _allocate_payment_group_counts(groups, settled_payments)
    payment_id = 0
    allocation_id = 0
    methods = ("BANK_TRANSFER", "ACH", "CARD", "CHEQUE")
    multi_invoice_payment_ids = []
    for group in groups:
        cursor = iter(
            store.query(
                "SELECT * FROM allocation_plan WHERE business_unit_id=? AND supplier_id=? AND currency_code=? ORDER BY plan_id",
                (group["business_unit_id"], group["supplier_id"], group["currency_code"]),
            )
        )
        for payment_number in range(1, group["payments"] + 1):
            payment_id += 1
            plans = [
                next(cursor)
                for _ in range(distribute(group["segments"], group["payments"], payment_number))
            ]
            allocated = sum((Decimal(plan["amount"]) for plan in plans), Decimal(0))
            unapplied = money(allocated * Decimal("0.10")) if payment_id % 10 == 0 else money(0)
            latest_posted = max(
                when(store.get("invoice_headers", plan["invoice_id"])["posted_at"])
                for plan in plans
            )
            settled = latest_posted + timedelta(days=4)
            store.add(
                "payment_headers",
                {
                    "payment_id": payment_id,
                    "business_unit_id": group["business_unit_id"],
                    "supplier_id": group["supplier_id"],
                    "payment_reference": f"PAY{payment_id:010}",
                    "payment_date": settled.date(),
                    "currency_code": group["currency_code"],
                    "payment_method": methods[payment_id % len(methods)],
                    "payment_type": "DISBURSEMENT",
                    "direction": 1,
                    "reverses_payment_id": None,
                    "payment_amount": allocated + unapplied,
                    "settled_at": settled,
                    "status": "SETTLED",
                    **stamp(settled - timedelta(hours=1), settled),
                },
            )
            if len({plan["invoice_id"] for plan in plans}) > 1:
                multi_invoice_payment_ids.append(payment_id)
            for plan in plans:
                allocation_id += 1
                allocated_at = settled + timedelta(hours=1)
                store.add(
                    "invoice_payment_allocations",
                    {
                        "allocation_id": allocation_id,
                        "payment_id": payment_id,
                        "invoice_id": plan["invoice_id"],
                        "allocation_reference": f"ALLOC{allocation_id:010}",
                        "allocated_at": allocated_at,
                        "allocated_amount": Decimal(plan["amount"]),
                        "direction": 1,
                        "reverses_allocation_id": None,
                        "status": "POSTED",
                        **stamp(allocated_at),
                    },
                )
    single_payments = [
        row[0]
        for row in store.query(
            "SELECT payment_id FROM invoice_payment_allocations GROUP BY payment_id HAVING count(*)=1 ORDER BY payment_id LIMIT ?",
            (negative_allocations,),
        )
    ]
    if len(single_payments) < negative_allocations:
        raise ValueError(
            "Not enough single-allocation payments for exact reversal fixtures; adjust scenario counts"
        )
    for identifier in range(settled_payments + 1, original_payments + 1):
        bu, supplier, currency = ctx.scope(identifier)
        created = ctx.as_of - timedelta(days=5) + timedelta(hours=9)
        store.add(
            "payment_headers",
            {
                "payment_id": identifier,
                "business_unit_id": bu,
                "supplier_id": supplier,
                "payment_reference": f"PAY{identifier:010}",
                "payment_date": created.date(),
                "currency_code": currency,
                "payment_method": methods[identifier % len(methods)],
                "payment_type": "DISBURSEMENT",
                "direction": 1,
                "reverses_payment_id": None,
                "payment_amount": money(100 + identifier),
                "settled_at": None,
                "status": ("DRAFT", "PENDING", "FAILED", "VOID")[identifier % 4],
                **stamp(created),
            },
        )
    payment_reversals = []
    deallocations = []
    for index, source_payment_id in enumerate(single_payments):
        source_payment = store.get("payment_headers", source_payment_id)
        source_allocation = dict(
            store.query(
                "SELECT * FROM invoice_payment_allocations WHERE payment_id=?", (source_payment_id,)
            ).fetchone()
        )
        if index < options["payment_reversals"]:
            identifier = original_payments + index + 1
            settled = ctx.as_of - timedelta(days=2) + timedelta(hours=11)
            header = dict(source_payment)
            header.update(
                {
                    "payment_id": identifier,
                    "payment_reference": f"PAYREV{identifier:010}",
                    "payment_date": settled.date(),
                    "payment_type": "REVERSAL",
                    "direction": -1,
                    "reverses_payment_id": source_payment_id,
                    "settled_at": settled,
                    **stamp(settled - timedelta(hours=1), settled),
                }
            )
            store.add("payment_headers", header)
            allocated_at = settled + timedelta(hours=1)
            payment_reversals.append(
                {"original_payment_id": source_payment_id, "reversal_payment_id": identifier}
            )
        else:
            identifier = source_payment_id
            allocated_at = ctx.as_of - timedelta(days=1) + timedelta(hours=10)
        allocation_id += 1
        reversal = dict(source_allocation)
        reversal.update(
            {
                "allocation_id": allocation_id,
                "payment_id": identifier,
                "allocation_reference": f"ALLOC-REV{allocation_id:010}",
                "allocated_at": allocated_at,
                "direction": -1,
                "reverses_allocation_id": source_allocation["allocation_id"],
                **stamp(allocated_at),
            }
        )
        store.add("invoice_payment_allocations", reversal)
        if index >= options["payment_reversals"]:
            deallocations.append(
                {
                    "original_allocation_id": source_allocation["allocation_id"],
                    "reversal_allocation_id": allocation_id,
                }
            )
    ctx.scenarios["payment_reversals"] = payment_reversals
    ctx.scenarios["allocation_deallocations"] = deallocations
    ctx.scenarios["multi_invoice_payment_ids"] = multi_invoice_payment_ids
