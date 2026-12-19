"""Render the executable source contract into repository documentation."""

from __future__ import annotations

from p2p_source.db import PROJECT_ROOT, read_contract


def main() -> None:
    contract = read_contract()
    lines = [
        "# Phase 2 source data dictionary",
        "",
        "Generated from `source_database/ddl/schema_contract.json`.",
        "",
        "The source contains 16 business tables in schema `p2p`. The separate "
        "`p2p_control` schema stores generator batch and operation evidence.",
        "",
        "Identity primary keys accept explicit seed IDs. All times are timezone-aware; "
        "business dates follow the business unit's named timezone. Financial values "
        "use exact decimals. Empty unquoted CSV fields represent NULL.",
        "",
    ]
    for table, info in contract["tables"].items():
        lines += [
            f"## {table}",
            "",
            f"Primary key: `{info['primary_key']}`.",
            "",
            "| Column | PostgreSQL type | Nullable | Identity |",
            "|---|---|---|---|",
        ]
        for column in info["columns"]:
            lines.append(
                f"| `{column['name']}` | `{column['type']}` | "
                f"{'Yes' if column['nullable'] else 'No'} | "
                f"{'Yes' if column.get('identity') else ''} |"
            )
        lines += ["", "### Relationships and constraints", ""]
        for name, target in info.get("foreign_keys", {}).items():
            lines.append(f"- Foreign key `{name}` → `{target}`; referenced rows use RESTRICT.")
        for columns in info.get("unique_constraints", []):
            lines.append("- Unique: " + ", ".join(f"`{column}`" for column in columns) + ".")
        for label, expression in info.get("checks", []):
            lines.append(f"- `{label}`: `{expression}`.")
        lines.append("")
    lines += [
        "## Cross-row and mutation rules",
        "",
        "`src/p2p_source/commands.py` validates header/line totals, organization and "
        "currency agreement, receipt inspection, posting chronology, financial reversal "
        "mirrors, and allocation caps inside locked transactions. Row-level DDL checks "
        "do not replace those application checks.",
        "",
        "The row guards prevent changing a primary key or created_at, generate updated_at "
        "on mutations, protect posted/settled financial records, prevent changes to the "
        "lines of posted invoices, and retain an assigned original promised date.",
        "",
        "`updated_at` is lineage, not a DMS source ordering sequence. Initial invoice "
        "posting updates that timestamp during the atomic load; seed CSV hashes and "
        "post-load database fingerprints therefore describe different representations.",
        "",
    ]
    path = PROJECT_ROOT / "docs/data_dictionary.md"
    path.write_text("\n".join(lines), encoding="utf-8")
    print(path.relative_to(PROJECT_ROOT))


if __name__ == "__main__":
    main()
