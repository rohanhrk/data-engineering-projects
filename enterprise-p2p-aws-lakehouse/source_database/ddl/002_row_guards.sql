-- PostgreSQL 17 mutation guards. Apply after 001_tables.sql.
-- Caller owns the transaction; this file never commits or relaxes constraints.
-- Posting commands still own locked cross-row validation, not an ordinary CHECK.

CREATE FUNCTION p2p.guard_row_identity_and_timestamps()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, p2p
AS $function$
BEGIN
    IF to_jsonb(NEW) -> TG_ARGV[0] IS DISTINCT FROM to_jsonb(OLD) -> TG_ARGV[0] THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = format('%I.%I: primary key %I is immutable', TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_ARGV[0]);
    END IF;
    IF NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = format('%I.%I: created_at is immutable', TG_TABLE_SCHEMA, TG_TABLE_NAME);
    END IF;
    -- Preserve strict row-local monotonicity even if the host clock steps back or
    -- seeded history has a future timestamp. This is NOT a source CDC sequence.
    NEW.updated_at := greatest(clock_timestamp(), OLD.updated_at + interval '1 microsecond');
    RETURN NEW;
END;
$function$;

DO $block$
DECLARE
    target record;
BEGIN
    FOR target IN
        SELECT * FROM (VALUES
            ('business_units', 'business_unit_id'),
            ('departments', 'department_id'),
            ('employees', 'employee_id'),
            ('suppliers', 'supplier_id'),
            ('items', 'item_id'),
            ('warehouses', 'warehouse_id'),
            ('requisition_headers', 'requisition_id'),
            ('requisition_lines', 'requisition_line_id'),
            ('purchase_order_headers', 'purchase_order_id'),
            ('purchase_order_lines', 'purchase_order_line_id'),
            ('receipt_headers', 'receipt_id'),
            ('receipt_lines', 'receipt_line_id'),
            ('invoice_headers', 'invoice_id'),
            ('invoice_lines', 'invoice_line_id'),
            ('payment_headers', 'payment_id'),
            ('invoice_payment_allocations', 'allocation_id')
        ) AS t(table_name, key_name)
    LOOP
        EXECUTE format(
            'CREATE TRIGGER a10_identity_and_timestamp BEFORE UPDATE ON p2p.%I '
            'FOR EACH ROW EXECUTE FUNCTION p2p.guard_row_identity_and_timestamps(%L)',
            target.table_name, target.key_name
        );
    END LOOP;
END;
$block$;

CREATE FUNCTION p2p.guard_final_financial_row()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, p2p
AS $function$
BEGIN
    IF OLD.status = TG_ARGV[0] THEN
        IF TG_OP = 'DELETE' THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = format('%I.%I: cannot delete a %s financial row; use a reversal', TG_TABLE_SCHEMA, TG_TABLE_NAME, OLD.status);
        END IF;
        IF (to_jsonb(NEW) - 'updated_at') IS DISTINCT FROM (to_jsonb(OLD) - 'updated_at') THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = format('%I.%I: %s financial fields and status are immutable; use a reversal', TG_TABLE_SCHEMA, TG_TABLE_NAME, OLD.status);
        END IF;
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$function$;

CREATE TRIGGER b20_final_invoice
BEFORE UPDATE OR DELETE ON p2p.invoice_headers
FOR EACH ROW EXECUTE FUNCTION p2p.guard_final_financial_row('POSTED');

CREATE TRIGGER b20_final_payment
BEFORE UPDATE OR DELETE ON p2p.payment_headers
FOR EACH ROW EXECUTE FUNCTION p2p.guard_final_financial_row('SETTLED');

CREATE TRIGGER b20_final_allocation
BEFORE UPDATE OR DELETE ON p2p.invoice_payment_allocations
FOR EACH ROW EXECUTE FUNCTION p2p.guard_final_financial_row('POSTED');

CREATE FUNCTION p2p.guard_invoice_line_parent()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, p2p
AS $function$
DECLARE
    invoice_ids bigint[];
    parent record;
BEGIN
    IF TG_OP = 'INSERT' THEN
        invoice_ids := ARRAY[NEW.invoice_id];
    ELSIF TG_OP = 'DELETE' THEN
        invoice_ids := ARRAY[OLD.invoice_id];
    ELSE
        invoice_ids := ARRAY[OLD.invoice_id, NEW.invoice_id];
    END IF;
    -- The parent row lock serializes a line change with a posting command.
    -- Ordered acquisition also makes a draft-to-draft move deterministic.
    FOR parent IN
        SELECT invoice_id, status
        FROM p2p.invoice_headers
        WHERE invoice_id = ANY(invoice_ids)
        ORDER BY invoice_id
        FOR UPDATE
    LOOP
        IF parent.status = 'POSTED' THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = format('p2p.invoice_lines: cannot %s lines of posted invoice %s; use a reversal', lower(TG_OP), parent.invoice_id);
        END IF;
    END LOOP;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$function$;

CREATE TRIGGER b20_invoice_parent
BEFORE INSERT OR UPDATE OR DELETE ON p2p.invoice_lines
FOR EACH ROW EXECUTE FUNCTION p2p.guard_invoice_line_parent();

CREATE FUNCTION p2p.guard_original_promise()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, p2p
AS $function$
BEGIN
    IF OLD.original_promised_date IS NOT NULL
       AND NEW.original_promised_date IS DISTINCT FROM OLD.original_promised_date THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'p2p.purchase_order_lines: original_promised_date is immutable after first assignment';
    END IF;
    RETURN NEW;
END;
$function$;

CREATE TRIGGER b20_original_promise
BEFORE UPDATE ON p2p.purchase_order_lines
FOR EACH ROW EXECUTE FUNCTION p2p.guard_original_promise();

COMMENT ON FUNCTION p2p.guard_row_identity_and_timestamps() IS
'PK and created_at are immutable; updated_at is generated on UPDATE and is not CDC ordering authority.';
COMMENT ON FUNCTION p2p.guard_final_financial_row() IS
'Posted/settled originals and reversals retain their financial eligibility; corrections require new signed rows.';
COMMENT ON FUNCTION p2p.guard_invoice_line_parent() IS
'Lock invoice parent before line mutation; posted documents cannot acquire, lose, or change lines.';
