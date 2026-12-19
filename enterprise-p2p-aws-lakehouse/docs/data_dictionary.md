# Phase 2 source data dictionary

Generated from `source_database/ddl/schema_contract.json`.

The source contains 16 business tables in schema `p2p`. The separate `p2p_control` schema stores generator batch and operation evidence.

Identity primary keys accept explicit seed IDs. All times are timezone-aware; business dates follow the business unit's named timezone. Financial values use exact decimals. Empty unquoted CSV fields represent NULL.

## business_units

Primary key: `business_unit_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `business_unit_id` | `BIGINT` | No | Yes |
| `business_unit_code` | `VARCHAR(30)` | No |  |
| `business_unit_name` | `VARCHAR(200)` | No |  |
| `country_code` | `CHAR(2)` | No |  |
| `functional_currency_code` | `CHAR(3)` | No |  |
| `business_timezone` | `VARCHAR(64)` | No |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Unique: `business_unit_code`.
- `status`: `status IN ('ACTIVE', 'INACTIVE')`.
- `currency`: `functional_currency_code IN ('INR', 'USD', 'EUR')`.
- `country`: `country_code ~ '^[A-Z]{2}$'`.
- `timezone`: `btrim(business_timezone) <> ''`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## departments

Primary key: `department_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `department_id` | `BIGINT` | No | Yes |
| `business_unit_id` | `BIGINT` | No |  |
| `department_code` | `VARCHAR(30)` | No |  |
| `department_name` | `VARCHAR(200)` | No |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `business_unit_id` → `business_units.business_unit_id`; referenced rows use RESTRICT.
- Unique: `business_unit_id`, `department_code`.
- `status`: `status IN ('ACTIVE', 'INACTIVE')`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## employees

Primary key: `employee_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `employee_id` | `BIGINT` | No | Yes |
| `department_id` | `BIGINT` | No |  |
| `employee_number` | `VARCHAR(30)` | No |  |
| `full_name` | `VARCHAR(200)` | No |  |
| `work_email` | `VARCHAR(254)` | No |  |
| `job_role` | `VARCHAR(60)` | No |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `department_id` → `departments.department_id`; referenced rows use RESTRICT.
- Unique: `employee_number`.
- Unique: `work_email`.
- `status`: `status IN ('ACTIVE', 'INACTIVE')`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## suppliers

Primary key: `supplier_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `supplier_id` | `BIGINT` | No | Yes |
| `supplier_code` | `VARCHAR(30)` | No |  |
| `legal_name` | `VARCHAR(200)` | No |  |
| `country_code` | `CHAR(2)` | No |  |
| `default_currency_code` | `CHAR(3)` | No |  |
| `payment_terms_days` | `SMALLINT` | No |  |
| `tax_identifier` | `VARCHAR(60)` | Yes |  |
| `contact_email` | `VARCHAR(254)` | Yes |  |
| `bank_account_token` | `VARCHAR(100)` | Yes |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Unique: `supplier_code`.
- `status`: `status IN ('ACTIVE', 'ON_HOLD', 'INACTIVE')`.
- `currency`: `default_currency_code IN ('INR', 'USD', 'EUR')`.
- `terms`: `payment_terms_days >= 0`.
- `country`: `country_code ~ '^[A-Z]{2}$'`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## items

Primary key: `item_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `item_id` | `BIGINT` | No | Yes |
| `item_code` | `VARCHAR(40)` | No |  |
| `item_name` | `VARCHAR(200)` | No |  |
| `category_code` | `VARCHAR(40)` | No |  |
| `unit_of_measure` | `VARCHAR(20)` | No |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Unique: `item_code`.
- `status`: `status IN ('ACTIVE', 'INACTIVE')`.
- `uom`: `btrim(unit_of_measure) <> ''`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## warehouses

Primary key: `warehouse_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `warehouse_id` | `BIGINT` | No | Yes |
| `business_unit_id` | `BIGINT` | No |  |
| `warehouse_code` | `VARCHAR(30)` | No |  |
| `warehouse_name` | `VARCHAR(200)` | No |  |
| `country_code` | `CHAR(2)` | No |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `business_unit_id` → `business_units.business_unit_id`; referenced rows use RESTRICT.
- Unique: `business_unit_id`, `warehouse_code`.
- `status`: `status IN ('ACTIVE', 'INACTIVE')`.
- `country`: `country_code ~ '^[A-Z]{2}$'`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## requisition_headers

Primary key: `requisition_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `requisition_id` | `BIGINT` | No | Yes |
| `business_unit_id` | `BIGINT` | No |  |
| `requisition_number` | `VARCHAR(40)` | No |  |
| `requester_employee_id` | `BIGINT` | No |  |
| `requested_at` | `TIMESTAMPTZ` | No |  |
| `currency_code` | `CHAR(3)` | No |  |
| `approved_at` | `TIMESTAMPTZ` | Yes |  |
| `approver_employee_id` | `BIGINT` | Yes |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `business_unit_id` → `business_units.business_unit_id`; referenced rows use RESTRICT.
- Foreign key `requester_employee_id` → `employees.employee_id`; referenced rows use RESTRICT.
- Foreign key `approver_employee_id` → `employees.employee_id`; referenced rows use RESTRICT.
- Unique: `business_unit_id`, `requisition_number`.
- `status`: `status IN ('DRAFT', 'SUBMITTED', 'APPROVED', 'REJECTED', 'CANCELLED', 'CLOSED')`.
- `currency`: `currency_code IN ('INR', 'USD', 'EUR')`.
- `requested_at`: `isfinite(requested_at)`.
- `approval`: `(approved_at IS NULL OR (isfinite(approved_at) AND approved_at >= requested_at)) AND (status <> 'APPROVED' OR (approved_at IS NOT NULL AND approver_employee_id IS NOT NULL))`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## requisition_lines

Primary key: `requisition_line_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `requisition_line_id` | `BIGINT` | No | Yes |
| `requisition_id` | `BIGINT` | No |  |
| `line_number` | `INTEGER` | No |  |
| `item_id` | `BIGINT` | No |  |
| `charge_department_id` | `BIGINT` | No |  |
| `requested_quantity` | `NUMERIC(18,4)` | No |  |
| `estimated_unit_price` | `NUMERIC(18,6)` | No |  |
| `required_by_date` | `DATE` | No |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `requisition_id` → `requisition_headers.requisition_id`; referenced rows use RESTRICT.
- Foreign key `item_id` → `items.item_id`; referenced rows use RESTRICT.
- Foreign key `charge_department_id` → `departments.department_id`; referenced rows use RESTRICT.
- Unique: `requisition_id`, `line_number`.
- `status`: `status IN ('OPEN', 'SOURCED', 'CANCELLED', 'CLOSED')`.
- `line_number`: `line_number > 0`.
- `quantity`: `requested_quantity > 0 AND requested_quantity < 'Infinity'::numeric`.
- `price`: `(estimated_unit_price >= 0 AND estimated_unit_price < 'Infinity'::numeric)`.
- `required_date`: `isfinite(required_by_date)`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## purchase_order_headers

Primary key: `purchase_order_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `purchase_order_id` | `BIGINT` | No | Yes |
| `business_unit_id` | `BIGINT` | No |  |
| `supplier_id` | `BIGINT` | No |  |
| `buyer_employee_id` | `BIGINT` | No |  |
| `po_number` | `VARCHAR(40)` | No |  |
| `currency_code` | `CHAR(3)` | No |  |
| `ordered_at` | `TIMESTAMPTZ` | No |  |
| `approved_at` | `TIMESTAMPTZ` | Yes |  |
| `agreed_payment_terms_days` | `SMALLINT` | No |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `business_unit_id` → `business_units.business_unit_id`; referenced rows use RESTRICT.
- Foreign key `supplier_id` → `suppliers.supplier_id`; referenced rows use RESTRICT.
- Foreign key `buyer_employee_id` → `employees.employee_id`; referenced rows use RESTRICT.
- Unique: `business_unit_id`, `po_number`.
- `status`: `status IN ('DRAFT', 'APPROVED', 'OPEN', 'CLOSED', 'CANCELLED')`.
- `currency`: `currency_code IN ('INR', 'USD', 'EUR')`.
- `terms`: `agreed_payment_terms_days >= 0`.
- `ordered_at`: `isfinite(ordered_at)`.
- `approval`: `(approved_at IS NULL OR (isfinite(approved_at) AND approved_at >= ordered_at)) AND (status NOT IN ('APPROVED', 'OPEN', 'CLOSED') OR approved_at IS NOT NULL)`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## purchase_order_lines

Primary key: `purchase_order_line_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `purchase_order_line_id` | `BIGINT` | No | Yes |
| `purchase_order_id` | `BIGINT` | No |  |
| `line_number` | `INTEGER` | No |  |
| `requisition_line_id` | `BIGINT` | Yes |  |
| `item_id` | `BIGINT` | No |  |
| `charge_department_id` | `BIGINT` | No |  |
| `warehouse_id` | `BIGINT` | No |  |
| `ordered_quantity` | `NUMERIC(18,4)` | No |  |
| `unit_price` | `NUMERIC(18,6)` | No |  |
| `line_discount_amount` | `NUMERIC(20,2)` | No |  |
| `line_net_amount` | `NUMERIC(20,2)` | No |  |
| `original_promised_date` | `DATE` | Yes |  |
| `promised_delivery_date` | `DATE` | Yes |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `purchase_order_id` → `purchase_order_headers.purchase_order_id`; referenced rows use RESTRICT.
- Foreign key `requisition_line_id` → `requisition_lines.requisition_line_id`; referenced rows use RESTRICT.
- Foreign key `item_id` → `items.item_id`; referenced rows use RESTRICT.
- Foreign key `charge_department_id` → `departments.department_id`; referenced rows use RESTRICT.
- Foreign key `warehouse_id` → `warehouses.warehouse_id`; referenced rows use RESTRICT.
- Unique: `purchase_order_id`, `line_number`.
- `status`: `status IN ('OPEN', 'CLOSED', 'CANCELLED')`.
- `line_number`: `line_number > 0`.
- `quantity`: `ordered_quantity > 0 AND ordered_quantity < 'Infinity'::numeric`.
- `amounts`: `(unit_price >= 0 AND unit_price < 'Infinity'::numeric) AND (line_discount_amount >= 0 AND line_discount_amount < 'Infinity'::numeric) AND (line_net_amount >= 0 AND line_net_amount < 'Infinity'::numeric)`.
- `net_equation`: `line_net_amount = round(ordered_quantity * unit_price - line_discount_amount, 2)`.
- `promised_dates`: `(original_promised_date IS NULL OR isfinite(original_promised_date)) AND (promised_delivery_date IS NULL OR isfinite(promised_delivery_date))`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## receipt_headers

Primary key: `receipt_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `receipt_id` | `BIGINT` | No | Yes |
| `business_unit_id` | `BIGINT` | No |  |
| `supplier_id` | `BIGINT` | No |  |
| `warehouse_id` | `BIGINT` | No |  |
| `receipt_number` | `VARCHAR(40)` | No |  |
| `received_at` | `TIMESTAMPTZ` | No |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `business_unit_id` → `business_units.business_unit_id`; referenced rows use RESTRICT.
- Foreign key `supplier_id` → `suppliers.supplier_id`; referenced rows use RESTRICT.
- Foreign key `warehouse_id` → `warehouses.warehouse_id`; referenced rows use RESTRICT.
- Unique: `business_unit_id`, `receipt_number`.
- `status`: `status IN ('RECEIVED', 'INSPECTED', 'VOID')`.
- `received_at`: `isfinite(received_at)`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## receipt_lines

Primary key: `receipt_line_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `receipt_line_id` | `BIGINT` | No | Yes |
| `receipt_id` | `BIGINT` | No |  |
| `purchase_order_line_id` | `BIGINT` | No |  |
| `line_number` | `INTEGER` | No |  |
| `received_quantity` | `NUMERIC(18,4)` | No |  |
| `accepted_quantity` | `NUMERIC(18,4)` | No |  |
| `rejected_quantity` | `NUMERIC(18,4)` | No |  |
| `inspected_at` | `TIMESTAMPTZ` | Yes |  |
| `rejection_reason` | `VARCHAR(100)` | Yes |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `receipt_id` → `receipt_headers.receipt_id`; referenced rows use RESTRICT.
- Foreign key `purchase_order_line_id` → `purchase_order_lines.purchase_order_line_id`; referenced rows use RESTRICT.
- Unique: `receipt_id`, `line_number`.
- `line_number`: `line_number > 0`.
- `quantities`: `(received_quantity >= 0 AND received_quantity < 'Infinity'::numeric) AND (accepted_quantity >= 0 AND accepted_quantity < 'Infinity'::numeric) AND (rejected_quantity >= 0 AND rejected_quantity < 'Infinity'::numeric)`.
- `inspection_quantity`: `accepted_quantity + rejected_quantity <= received_quantity`.
- `rejection_reason`: `rejected_quantity = 0 OR (rejection_reason IS NOT NULL AND btrim(rejection_reason) <> '')`.
- `inspected_at`: `inspected_at IS NULL OR isfinite(inspected_at)`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## invoice_headers

Primary key: `invoice_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `invoice_id` | `BIGINT` | No | Yes |
| `business_unit_id` | `BIGINT` | No |  |
| `supplier_id` | `BIGINT` | No |  |
| `supplier_invoice_number` | `VARCHAR(80)` | No |  |
| `invoice_date` | `DATE` | No |  |
| `due_date` | `DATE` | No |  |
| `currency_code` | `CHAR(3)` | No |  |
| `agreed_payment_terms_days` | `SMALLINT` | No |  |
| `document_type` | `VARCHAR(20)` | No |  |
| `direction` | `SMALLINT` | No |  |
| `reverses_invoice_id` | `BIGINT` | Yes |  |
| `net_amount` | `NUMERIC(20,2)` | No |  |
| `tax_amount` | `NUMERIC(20,2)` | No |  |
| `freight_amount` | `NUMERIC(20,2)` | No |  |
| `gross_amount` | `NUMERIC(20,2)` | No |  |
| `posted_at` | `TIMESTAMPTZ` | Yes |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `business_unit_id` → `business_units.business_unit_id`; referenced rows use RESTRICT.
- Foreign key `supplier_id` → `suppliers.supplier_id`; referenced rows use RESTRICT.
- Foreign key `reverses_invoice_id` → `invoice_headers.invoice_id`; referenced rows use RESTRICT.
- Unique: `reverses_invoice_id`.
- `status`: `status IN ('DRAFT', 'VALIDATED', 'ON_HOLD', 'APPROVED', 'POSTED', 'VOID')`.
- `currency`: `currency_code IN ('INR', 'USD', 'EUR')`.
- `terms`: `agreed_payment_terms_days >= 0`.
- `document_direction`: `(document_type = 'INVOICE' AND direction = 1 AND reverses_invoice_id IS NULL) OR (document_type = 'REVERSAL' AND direction = -1 AND reverses_invoice_id IS NOT NULL AND reverses_invoice_id <> invoice_id)`.
- `amounts`: `(net_amount >= 0 AND net_amount < 'Infinity'::numeric) AND (tax_amount >= 0 AND tax_amount < 'Infinity'::numeric) AND (freight_amount >= 0 AND freight_amount < 'Infinity'::numeric) AND gross_amount > 0 AND gross_amount < 'Infinity'::numeric`.
- `gross_equation`: `gross_amount = net_amount + tax_amount + freight_amount`.
- `business_dates`: `isfinite(invoice_date) AND isfinite(due_date) AND (document_type = 'REVERSAL' OR due_date >= invoice_date)`.
- `posting`: `(posted_at IS NULL OR isfinite(posted_at)) AND (status <> 'POSTED' OR posted_at IS NOT NULL)`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## invoice_lines

Primary key: `invoice_line_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `invoice_line_id` | `BIGINT` | No | Yes |
| `invoice_id` | `BIGINT` | No |  |
| `line_number` | `INTEGER` | No |  |
| `purchase_order_line_id` | `BIGINT` | No |  |
| `item_id` | `BIGINT` | No |  |
| `reverses_invoice_line_id` | `BIGINT` | Yes |  |
| `invoiced_quantity` | `NUMERIC(18,4)` | No |  |
| `unit_price` | `NUMERIC(18,6)` | No |  |
| `line_discount_amount` | `NUMERIC(20,2)` | No |  |
| `net_amount` | `NUMERIC(20,2)` | No |  |
| `tax_amount` | `NUMERIC(20,2)` | No |  |
| `allocated_freight_amount` | `NUMERIC(20,2)` | No |  |
| `gross_amount` | `NUMERIC(20,2)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `invoice_id` → `invoice_headers.invoice_id`; referenced rows use RESTRICT.
- Foreign key `purchase_order_line_id` → `purchase_order_lines.purchase_order_line_id`; referenced rows use RESTRICT.
- Foreign key `item_id` → `items.item_id`; referenced rows use RESTRICT.
- Foreign key `reverses_invoice_line_id` → `invoice_lines.invoice_line_id`; referenced rows use RESTRICT.
- Unique: `invoice_id`, `line_number`.
- Unique: `reverses_invoice_line_id`.
- `line_number`: `line_number > 0`.
- `quantity`: `invoiced_quantity > 0 AND invoiced_quantity < 'Infinity'::numeric`.
- `amounts`: `(unit_price >= 0 AND unit_price < 'Infinity'::numeric) AND (line_discount_amount >= 0 AND line_discount_amount < 'Infinity'::numeric) AND (net_amount >= 0 AND net_amount < 'Infinity'::numeric) AND (tax_amount >= 0 AND tax_amount < 'Infinity'::numeric) AND (allocated_freight_amount >= 0 AND allocated_freight_amount < 'Infinity'::numeric) AND gross_amount > 0 AND gross_amount < 'Infinity'::numeric`.
- `net_equation`: `net_amount = round(invoiced_quantity * unit_price - line_discount_amount, 2)`.
- `gross_equation`: `gross_amount = net_amount + tax_amount + allocated_freight_amount`.
- `reversal_not_self`: `reverses_invoice_line_id IS NULL OR reverses_invoice_line_id <> invoice_line_id`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## payment_headers

Primary key: `payment_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `payment_id` | `BIGINT` | No | Yes |
| `business_unit_id` | `BIGINT` | No |  |
| `supplier_id` | `BIGINT` | No |  |
| `payment_reference` | `VARCHAR(80)` | No |  |
| `payment_date` | `DATE` | No |  |
| `currency_code` | `CHAR(3)` | No |  |
| `payment_method` | `VARCHAR(20)` | No |  |
| `payment_type` | `VARCHAR(20)` | No |  |
| `direction` | `SMALLINT` | No |  |
| `reverses_payment_id` | `BIGINT` | Yes |  |
| `payment_amount` | `NUMERIC(20,2)` | No |  |
| `settled_at` | `TIMESTAMPTZ` | Yes |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `business_unit_id` → `business_units.business_unit_id`; referenced rows use RESTRICT.
- Foreign key `supplier_id` → `suppliers.supplier_id`; referenced rows use RESTRICT.
- Foreign key `reverses_payment_id` → `payment_headers.payment_id`; referenced rows use RESTRICT.
- Unique: `business_unit_id`, `payment_reference`.
- Unique: `reverses_payment_id`.
- `status`: `status IN ('DRAFT', 'PENDING', 'SETTLED', 'FAILED', 'VOID')`.
- `currency`: `currency_code IN ('INR', 'USD', 'EUR')`.
- `method`: `payment_method IN ('BANK_TRANSFER', 'ACH', 'CARD', 'CHEQUE')`.
- `document_direction`: `(payment_type = 'DISBURSEMENT' AND direction = 1 AND reverses_payment_id IS NULL) OR (payment_type = 'REVERSAL' AND direction = -1 AND reverses_payment_id IS NOT NULL AND reverses_payment_id <> payment_id)`.
- `amount`: `payment_amount > 0 AND payment_amount < 'Infinity'::numeric`.
- `payment_date`: `isfinite(payment_date)`.
- `settlement`: `(settled_at IS NULL OR isfinite(settled_at)) AND (status <> 'SETTLED' OR settled_at IS NOT NULL)`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## invoice_payment_allocations

Primary key: `allocation_id`.

| Column | PostgreSQL type | Nullable | Identity |
|---|---|---|---|
| `allocation_id` | `BIGINT` | No | Yes |
| `payment_id` | `BIGINT` | No |  |
| `invoice_id` | `BIGINT` | No |  |
| `allocation_reference` | `VARCHAR(80)` | No |  |
| `allocated_at` | `TIMESTAMPTZ` | No |  |
| `allocated_amount` | `NUMERIC(20,2)` | No |  |
| `direction` | `SMALLINT` | No |  |
| `reverses_allocation_id` | `BIGINT` | Yes |  |
| `status` | `VARCHAR(20)` | No |  |
| `created_at` | `TIMESTAMPTZ` | No |  |
| `updated_at` | `TIMESTAMPTZ` | No |  |

### Relationships and constraints

- Foreign key `payment_id` → `payment_headers.payment_id`; referenced rows use RESTRICT.
- Foreign key `invoice_id` → `invoice_headers.invoice_id`; referenced rows use RESTRICT.
- Foreign key `reverses_allocation_id` → `invoice_payment_allocations.allocation_id`; referenced rows use RESTRICT.
- Unique: `payment_id`, `allocation_reference`.
- Unique: `reverses_allocation_id`.
- `status`: `status IN ('DRAFT', 'POSTED', 'VOID')`.
- `amount`: `allocated_amount > 0 AND allocated_amount < 'Infinity'::numeric`.
- `direction`: `(direction = 1 AND reverses_allocation_id IS NULL) OR (direction = -1 AND reverses_allocation_id IS NOT NULL AND reverses_allocation_id <> allocation_id)`.
- `allocated_at`: `isfinite(allocated_at)`.
- `timestamps`: `isfinite(created_at) AND isfinite(updated_at) AND updated_at >= created_at`.

## Cross-row and mutation rules

`src/p2p_source/commands.py` validates header/line totals, organization and currency agreement, receipt inspection, posting chronology, financial reversal mirrors, and allocation caps inside locked transactions. Row-level DDL checks do not replace those application checks.

The row guards prevent changing a primary key or created_at, generate updated_at on mutations, protect posted/settled financial records, prevent changes to the lines of posted invoices, and retain an assigned original promised date.

`updated_at` is lineage, not a DMS source ordering sequence. Initial invoice posting updates that timestamp during the atomic load; seed CSV hashes and post-load database fingerprints therefore describe different representations.
