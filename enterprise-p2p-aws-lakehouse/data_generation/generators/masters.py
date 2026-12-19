"""Synthetic master data; all identities are deterministic and fictitious."""

from datetime import timedelta

from .context import Context, stamp


def generate_masters(ctx: Context) -> None:
    store, counts = ctx.store, ctx.counts
    created = ctx.as_of - timedelta(days=365)
    countries = ("IN", "US", "DE")
    zones = ("Asia/Kolkata", "America/New_York", "Europe/Berlin")
    for identifier in range(1, counts["business_units"] + 1):
        position = (identifier - 1) % 3
        store.add(
            "business_units",
            {
                "business_unit_id": identifier,
                "business_unit_code": f"BU{identifier:05}",
                "business_unit_name": f"Synthetic {('India', 'Americas', 'Europe')[position]} Unit {identifier}",
                "country_code": countries[position],
                "functional_currency_code": ctx.currencies[position],
                "business_timezone": zones[position],
                "status": "ACTIVE",
                **stamp(created),
            },
        )
        ctx.departments_by_bu[identifier] = []
        ctx.employees_by_bu[identifier] = []
        ctx.warehouses_by_bu[identifier] = []
    for identifier in range(1, counts["departments"] + 1):
        bu = 1 + (identifier - 1) % counts["business_units"]
        ctx.departments_by_bu[bu].append(identifier)
        store.add(
            "departments",
            {
                "department_id": identifier,
                "business_unit_id": bu,
                "department_code": f"D{identifier:06}",
                "department_name": (
                    "Operations",
                    "Engineering",
                    "Finance",
                    "Facilities",
                    "Procurement",
                )[(identifier - 1) % 5],
                "status": "ACTIVE",
                **stamp(created),
            },
        )
    for identifier in range(1, counts["employees"] + 1):
        department = 1 + (identifier - 1) % counts["departments"]
        bu = 1 + (department - 1) % counts["business_units"]
        ctx.employees_by_bu[bu].append(identifier)
        store.add(
            "employees",
            {
                "employee_id": identifier,
                "department_id": department,
                "employee_number": f"EMP{identifier:08}",
                "full_name": ctx.fake.name(),
                "work_email": f"employee{identifier}@synthetic.example",
                "job_role": ("BUYER", "REQUESTER", "APPROVER", "FINANCE_ANALYST")[identifier % 4],
                "status": "ACTIVE",
                **stamp(created),
            },
        )
    for identifier in range(1, counts["suppliers"] + 1):
        position = identifier % 3
        store.add(
            "suppliers",
            {
                "supplier_id": identifier,
                "supplier_code": f"SUP{identifier:07}",
                "legal_name": f"{ctx.fake.company()} [Synthetic {identifier}]",
                "country_code": countries[position],
                "default_currency_code": ctx.currencies[position],
                "payment_terms_days": ctx.terms(identifier),
                "tax_identifier": f"SYNTHETIC-TAX-{identifier:07}",
                "contact_email": f"supplier{identifier}@synthetic.example",
                "bank_account_token": f"SYNTHETIC-NONPAYABLE-TOKEN-{identifier:07}",
                "status": "ACTIVE",
                **stamp(created),
            },
        )
    categories = ("IT_HARDWARE", "OFFICE", "PACKAGING", "ELECTRICAL", "MAINTENANCE")
    for identifier in range(1, counts["items"] + 1):
        store.add(
            "items",
            {
                "item_id": identifier,
                "item_code": f"ITEM{identifier:08}",
                "item_name": f"{ctx.fake.word().title()} {categories[identifier % 5].lower()} part {identifier}",
                "category_code": categories[identifier % 5],
                "unit_of_measure": ("EA", "BOX", "KG", "METER")[identifier % 4],
                "status": "ACTIVE",
                **stamp(created),
            },
        )
    for identifier in range(1, counts["warehouses"] + 1):
        bu = 1 + (identifier - 1) % counts["business_units"]
        ctx.warehouses_by_bu[bu].append(identifier)
        store.add(
            "warehouses",
            {
                "warehouse_id": identifier,
                "business_unit_id": bu,
                "warehouse_code": f"WH{identifier:06}",
                "warehouse_name": f"Synthetic warehouse {identifier}",
                "country_code": countries[(bu - 1) % 3],
                "status": "ACTIVE",
                **stamp(created),
            },
        )
