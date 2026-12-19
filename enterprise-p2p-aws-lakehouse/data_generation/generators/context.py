"""Shared deterministic utilities and generation state."""

from __future__ import annotations

import hashlib
import random
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from faker import Faker

from .storage import Store

CENT = Decimal("0.01")
QUANTITY = Decimal("0.0001")
PRICE = Decimal("0.000001")


def money(value: Decimal | int | str) -> Decimal:
    return Decimal(value).quantize(CENT, rounding=ROUND_HALF_UP)


def quantity(value: Decimal | int | str) -> Decimal:
    return Decimal(value).quantize(QUANTITY, rounding=ROUND_HALF_UP)


def stamp(created: datetime, updated: datetime | None = None) -> dict[str, datetime]:
    return {"created_at": created, "updated_at": updated or created}


def when(value: str) -> datetime:
    return datetime.fromisoformat(value)


def distribute(total: int, groups: int, index: int) -> int:
    """Number in a one-based group; exact total, stable first-remainder rule."""
    base, remainder = divmod(total, groups)
    return base + (index <= remainder)


class Context:
    def __init__(self, config: dict[str, Any], store: Store):
        self.config, self.store = config, store
        self.counts, self.options = config["counts"], config["scenarios"]
        self.as_of = datetime.fromisoformat(config["as_of_date"]).replace(tzinfo=UTC)
        self.fake = Faker("en_US")
        self.fake.seed_instance(config["seed"])
        self.scenarios: dict[str, Any] = {}
        self.currencies = ("INR", "USD", "EUR")
        self.cancelled_pos = int(
            Decimal(self.options["cancelled_po_fraction"]) * self.counts["purchase_order_headers"]
        )
        self.draft_pos = int(
            Decimal(self.options["draft_po_fraction"]) * self.counts["purchase_order_headers"]
        )
        self.active_pos = (
            self.counts["purchase_order_headers"] - self.cancelled_pos - self.draft_pos
        )
        self.departments_by_bu: dict[int, list[int]] = {}
        self.employees_by_bu: dict[int, list[int]] = {}
        self.warehouses_by_bu: dict[int, list[int]] = {}

    def rng(self, domain: str, identifier: int) -> random.Random:
        material = f"{self.config['seed']}:{domain}:{identifier}".encode()
        return random.Random(int.from_bytes(hashlib.sha256(material).digest()[:16]))

    def scope(self, identifier: int) -> tuple[int, int, str]:
        suppliers = self.counts["suppliers"]
        bu_count = self.counts["business_units"]
        supplier = (
            1 if identifier % 4 == 0 else 1 + (identifier * 17 + self.config["seed"]) % suppliers
        )
        bu = 1 + ((identifier if supplier == 1 else supplier - 1) % bu_count)
        return bu, supplier, self.currencies[(bu - 1) % 3]

    def order_time(self, identifier: int) -> datetime:
        return (
            self.as_of
            - timedelta(days=60 + self.rng("order-date", identifier).randrange(270))
            + timedelta(hours=9)
        )

    def pick(self, mapping: dict[int, list[int]], bu: int, domain: str, identifier: int) -> int:
        values = mapping[bu]
        return values[self.rng(domain, identifier).randrange(len(values))]

    def terms(self, supplier_id: int) -> int:
        return (15, 30, 45, 60)[supplier_id % 4]
