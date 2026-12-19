-- Run only against an isolated PostgreSQL 17 test database after schema setup.
-- Example: psql "$P2P_TEST_DSN" -v ON_ERROR_STOP=1 -f tests/sql/001_source_guards.sql
-- Explicit negative fixture IDs avoid sequence consumption. All fixtures roll back.
-- Cross-row command/business validation is tested in the Python command tests.

BEGIN;
SET LOCAL TIME ZONE 'UTC';

CREATE FUNCTION pg_temp.expect_sqlstate(statement text, expected_state text, label text)
RETURNS void LANGUAGE plpgsql AS $function$
DECLARE
    actual_state text;
BEGIN
    BEGIN
        EXECUTE statement;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS actual_state = RETURNED_SQLSTATE;
        IF actual_state = expected_state THEN
            RETURN;
        END IF;
        RAISE EXCEPTION '%: expected SQLSTATE %, got %', label, expected_state, actual_state;
    END;
    RAISE EXCEPTION '%: expected SQLSTATE %, but statement succeeded', label, expected_state;
END;
$function$;

DO $block$
BEGIN
    IF (SELECT count(*) FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'p2p' AND c.relkind = 'r') <> 16 THEN
        RAISE EXCEPTION 'Expected exactly sixteen p2p source tables';
    END IF;
END;
$block$;

INSERT INTO p2p.business_units
    (business_unit_id, business_unit_code, business_unit_name, country_code,
     functional_currency_code, business_timezone, status)
VALUES (-91000, 'SQL_TEST_BU', 'SQL test business unit', 'IN', 'INR', 'Asia/Kolkata', 'ACTIVE');
INSERT INTO p2p.departments (department_id, business_unit_id, department_code, department_name, status)
VALUES (-91000, -91000, 'SQL_TEST_DEPT', 'SQL test department', 'ACTIVE');
INSERT INTO p2p.employees (employee_id, department_id, employee_number, full_name, work_email, job_role, status)
VALUES (-91000, -91000, 'SQL_TEST_EMP', 'Synthetic test buyer', 'sql-test@example.invalid', 'BUYER', 'ACTIVE');
INSERT INTO p2p.suppliers (supplier_id, supplier_code, legal_name, country_code, default_currency_code, payment_terms_days, status)
VALUES (-91000, 'SQL_TEST_SUP', 'Synthetic SQL supplier', 'IN', 'INR', 30, 'ACTIVE');
INSERT INTO p2p.items (item_id, item_code, item_name, category_code, unit_of_measure, status)
VALUES (-91000, 'SQL_TEST_ITEM', 'Synthetic SQL item', 'TEST', 'EA', 'ACTIVE');
INSERT INTO p2p.warehouses (warehouse_id, business_unit_id, warehouse_code, warehouse_name, country_code, status)
VALUES (-91000, -91000, 'SQL_TEST_WH', 'SQL test warehouse', 'IN', 'ACTIVE');
INSERT INTO p2p.purchase_order_headers
    (purchase_order_id, business_unit_id, supplier_id, buyer_employee_id, po_number,
     currency_code, ordered_at, approved_at, agreed_payment_terms_days, status)
VALUES (-91000, -91000, -91000, -91000, 'SQL_TEST_PO', 'INR', '2026-01-01T09:00:00Z',
        '2026-01-01T10:00:00Z', 30, 'OPEN');
INSERT INTO p2p.purchase_order_lines
    (purchase_order_line_id, purchase_order_id, line_number, item_id, charge_department_id,
     warehouse_id, ordered_quantity, unit_price, line_discount_amount, line_net_amount,
     original_promised_date, promised_delivery_date, status)
VALUES (-91000, -91000, 1, -91000, -91000, -91000, 10, 10, 0, 100,
        '2026-01-15', '2026-01-15', 'OPEN');
INSERT INTO p2p.receipt_headers
    (receipt_id, business_unit_id, supplier_id, warehouse_id, receipt_number, received_at, status)
VALUES (-91000, -91000, -91000, -91000, 'SQL_TEST_RECEIPT', '2026-01-10T09:00:00Z', 'INSPECTED');
INSERT INTO p2p.receipt_lines
    (receipt_line_id, receipt_id, purchase_order_line_id, line_number,
     received_quantity, accepted_quantity, rejected_quantity, inspected_at, rejection_reason)
VALUES (-91000, -91000, -91000, 1, 10, 9, 1, '2026-01-10T11:00:00Z', 'SYNTHETIC_DAMAGE');
INSERT INTO p2p.invoice_headers
    (invoice_id, business_unit_id, supplier_id, supplier_invoice_number, invoice_date, due_date,
     currency_code, agreed_payment_terms_days, document_type, direction,
     net_amount, tax_amount, freight_amount, gross_amount, status)
VALUES (-91000, -91000, -91000, 'SQL_TEST_INVOICE', '2026-01-10', '2026-02-09',
        'INR', 30, 'INVOICE', 1, 100, 10, 0, 110, 'DRAFT');
INSERT INTO p2p.invoice_lines
    (invoice_line_id, invoice_id, line_number, purchase_order_line_id, item_id, invoiced_quantity,
     unit_price, line_discount_amount, net_amount, tax_amount, allocated_freight_amount, gross_amount)
VALUES (-91000, -91000, 1, -91000, -91000, 10, 10, 0, 100, 10, 0, 110);
INSERT INTO p2p.payment_headers
    (payment_id, business_unit_id, supplier_id, payment_reference, payment_date, currency_code,
     payment_method, payment_type, direction, payment_amount, status)
VALUES (-91000, -91000, -91000, 'SQL_TEST_PAYMENT', '2026-01-12', 'INR', 'BANK_TRANSFER',
        'DISBURSEMENT', 1, 110, 'PENDING');
INSERT INTO p2p.invoice_payment_allocations
    (allocation_id, payment_id, invoice_id, allocation_reference, allocated_at, allocated_amount, direction, status)
VALUES (-91000, -91000, -91000, 'SQL_TEST_ALLOCATION', '2026-01-12T09:00:00Z', 110, 1, 'DRAFT');

-- Structurally valid business duplicates are permitted; source keys remain unique.
INSERT INTO p2p.invoice_headers
    (invoice_id, business_unit_id, supplier_id, supplier_invoice_number, invoice_date, due_date,
     currency_code, agreed_payment_terms_days, document_type, direction,
     net_amount, tax_amount, freight_amount, gross_amount, status)
SELECT -91001, business_unit_id, supplier_id, supplier_invoice_number, invoice_date, due_date,
       currency_code, agreed_payment_terms_days, document_type, direction,
       net_amount, tax_amount, freight_amount, gross_amount, 'DRAFT'
FROM p2p.invoice_headers WHERE invoice_id = -91000;
DELETE FROM p2p.invoice_headers WHERE invoice_id = -91001;

SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.suppliers SET legal_name = NULL WHERE supplier_id = -91000$$,
    '23502', 'required supplier name');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.suppliers SET status = 'UNKNOWN' WHERE supplier_id = -91000$$,
    '23514', 'invalid supplier status');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.suppliers SET supplier_id = -91001 WHERE supplier_id = -91000$$,
    '23514', 'immutable source primary key');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.suppliers SET created_at = created_at - interval '1 day' WHERE supplier_id = -91000$$,
    '23514', 'immutable source creation timestamp');
SELECT pg_temp.expect_sqlstate(
    $$DELETE FROM p2p.suppliers WHERE supplier_id = -91000$$,
    '23503', 'referenced master deletion restricted');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.purchase_order_lines SET ordered_quantity = 'NaN'::numeric WHERE purchase_order_line_id = -91000$$,
    '23514', 'nonfinite numeric quantity');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.invoice_lines SET net_amount = 101, gross_amount = 111 WHERE invoice_line_id = -91000$$,
    '23514', 'invoice quantity price equation');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.invoice_headers SET gross_amount = 111 WHERE invoice_id = -91000$$,
    '23514', 'invoice component equation');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.receipt_lines SET accepted_quantity = 10 WHERE receipt_line_id = -91000$$,
    '23514', 'accepted plus rejected cannot exceed received');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.receipt_lines SET rejection_reason = NULL WHERE receipt_line_id = -91000$$,
    '23514', 'rejection evidence mandatory');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.purchase_order_lines SET original_promised_date = '2026-01-20' WHERE purchase_order_line_id = -91000$$,
    '23514', 'original promise preserved');
UPDATE p2p.purchase_order_lines SET promised_delivery_date = '2026-01-20'
WHERE purchase_order_line_id = -91000;

DO $block$
DECLARE
    old_timestamp timestamptz;
    new_timestamp timestamptz;
BEGIN
    SELECT updated_at INTO old_timestamp FROM p2p.suppliers WHERE supplier_id = -91000;
    UPDATE p2p.suppliers SET payment_terms_days = 45 WHERE supplier_id = -91000;
    SELECT updated_at INTO new_timestamp FROM p2p.suppliers WHERE supplier_id = -91000;
    IF new_timestamp <= old_timestamp THEN
        RAISE EXCEPTION 'updated_at failed to advance on mutation';
    END IF;
END;
$block$;

UPDATE p2p.invoice_headers SET status = 'POSTED', posted_at = '2026-01-10T12:00:00Z'
WHERE invoice_id = -91000;
UPDATE p2p.payment_headers SET status = 'SETTLED', settled_at = '2026-01-12T09:00:00Z'
WHERE payment_id = -91000;
UPDATE p2p.invoice_payment_allocations SET status = 'POSTED' WHERE allocation_id = -91000;

SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.invoice_headers SET status = 'VOID' WHERE invoice_id = -91000$$,
    '23514', 'posted invoice cannot disappear by status change');
SELECT pg_temp.expect_sqlstate(
    $$DELETE FROM p2p.invoice_headers WHERE invoice_id = -91000$$,
    '23514', 'posted invoice cannot be deleted');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.invoice_lines SET unit_price = unit_price WHERE invoice_line_id = -91000$$,
    '23514', 'posted invoice line cannot change');
SELECT pg_temp.expect_sqlstate(
    $$DELETE FROM p2p.invoice_lines WHERE invoice_line_id = -91000$$,
    '23514', 'posted invoice line cannot be deleted');
SELECT pg_temp.expect_sqlstate(
    $$INSERT INTO p2p.invoice_lines
      (invoice_line_id, invoice_id, line_number, purchase_order_line_id, item_id, invoiced_quantity,
       unit_price, line_discount_amount, net_amount, tax_amount, allocated_freight_amount, gross_amount)
      VALUES (-91001, -91000, 2, -91000, -91000, 1, 10, 0, 10, 1, 0, 11)$$,
    '23514', 'posted invoice cannot acquire another line');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.payment_headers SET status = 'VOID' WHERE payment_id = -91000$$,
    '23514', 'settled payment cannot disappear by status change');
SELECT pg_temp.expect_sqlstate(
    $$DELETE FROM p2p.payment_headers WHERE payment_id = -91000$$,
    '23514', 'settled payment cannot be deleted');
SELECT pg_temp.expect_sqlstate(
    $$UPDATE p2p.invoice_payment_allocations SET allocated_amount = 100 WHERE allocation_id = -91000$$,
    '23514', 'posted allocation cannot change');
SELECT pg_temp.expect_sqlstate(
    $$DELETE FROM p2p.invoice_payment_allocations WHERE allocation_id = -91000$$,
    '23514', 'posted allocation cannot be deleted');

-- Valid explicit reversal fixture: deallocate, reverse invoice, reverse unapplied cash.
-- Invoice reversal is issued AFTER the original due date; that date is lineage only.
INSERT INTO p2p.invoice_payment_allocations
    (allocation_id, payment_id, invoice_id, allocation_reference, allocated_at, allocated_amount,
     direction, reverses_allocation_id, status)
VALUES (-91001, -91000, -91000, 'SQL_TEST_DEALLOCATE', '2026-03-01T09:00:00Z', 110, -1, -91000, 'POSTED');
INSERT INTO p2p.invoice_headers
    (invoice_id, business_unit_id, supplier_id, supplier_invoice_number, invoice_date, due_date,
     currency_code, agreed_payment_terms_days, document_type, direction, reverses_invoice_id,
     net_amount, tax_amount, freight_amount, gross_amount, status)
VALUES (-91001, -91000, -91000, 'SQL_TEST_INVOICE_REV', '2026-03-01', '2026-02-09',
        'INR', 30, 'REVERSAL', -1, -91000, 100, 10, 0, 110, 'DRAFT');
INSERT INTO p2p.invoice_lines
    (invoice_line_id, invoice_id, line_number, purchase_order_line_id, item_id, reverses_invoice_line_id,
     invoiced_quantity, unit_price, line_discount_amount, net_amount, tax_amount, allocated_freight_amount, gross_amount)
VALUES (-91001, -91001, 1, -91000, -91000, -91000, 10, 10, 0, 100, 10, 0, 110);
UPDATE p2p.invoice_headers SET status = 'POSTED', posted_at = '2026-03-01T09:00:00Z'
WHERE invoice_id = -91001;
INSERT INTO p2p.payment_headers
    (payment_id, business_unit_id, supplier_id, payment_reference, payment_date, currency_code,
     payment_method, payment_type, direction, reverses_payment_id, payment_amount, settled_at, status)
VALUES (-91001, -91000, -91000, 'SQL_TEST_PAYMENT_REV', '2026-03-01', 'INR', 'BANK_TRANSFER',
        'REVERSAL', -1, -91000, 110, '2026-03-01T09:00:00Z', 'SETTLED');

SELECT pg_temp.expect_sqlstate(
    $$INSERT INTO p2p.invoice_payment_allocations
      (allocation_id, payment_id, invoice_id, allocation_reference, allocated_at, allocated_amount,
       direction, reverses_allocation_id, status)
      VALUES (-91002, -91000, -91000, 'SQL_TEST_DOUBLE_REV', '2026-03-01T09:00:00Z', 110, -1, -91000, 'POSTED')$$,
    '23505', 'full allocation can be reversed only once');

DO $block$
BEGIN
    IF (SELECT sum(direction * gross_amount) FROM p2p.invoice_headers WHERE invoice_id IN (-91000, -91001)) <> 0
       OR (SELECT sum(direction * payment_amount) FROM p2p.payment_headers WHERE payment_id IN (-91000, -91001)) <> 0
       OR (SELECT sum(direction * allocated_amount) FROM p2p.invoice_payment_allocations WHERE allocation_id IN (-91000, -91001)) <> 0 THEN
        RAISE EXCEPTION 'Full signed reversals failed to net to zero';
    END IF;
END;
$block$;

ROLLBACK;
