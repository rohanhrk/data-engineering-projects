-- PostgreSQL 17 referencing-side and business-lookup indexes.
-- PK/UNIQUE indexes already cover a FK when that FK is their leading column.
-- Caller owns the transaction.
CREATE INDEX ix_employees_department_id ON p2p.employees (department_id);
CREATE INDEX ix_requisition_headers_requester_employee_id ON p2p.requisition_headers (requester_employee_id);
CREATE INDEX ix_requisition_headers_approver_employee_id ON p2p.requisition_headers (approver_employee_id);
CREATE INDEX ix_requisition_lines_item_id ON p2p.requisition_lines (item_id);
CREATE INDEX ix_requisition_lines_charge_department_id ON p2p.requisition_lines (charge_department_id);
CREATE INDEX ix_purchase_order_headers_supplier_id ON p2p.purchase_order_headers (supplier_id);
CREATE INDEX ix_purchase_order_headers_buyer_employee_id ON p2p.purchase_order_headers (buyer_employee_id);
CREATE INDEX ix_po_bu_ordered_at ON p2p.purchase_order_headers (business_unit_id, ordered_at);
CREATE INDEX ix_purchase_order_lines_requisition_line_id ON p2p.purchase_order_lines (requisition_line_id);
CREATE INDEX ix_purchase_order_lines_item_id ON p2p.purchase_order_lines (item_id);
CREATE INDEX ix_purchase_order_lines_charge_department_id ON p2p.purchase_order_lines (charge_department_id);
CREATE INDEX ix_purchase_order_lines_warehouse_id ON p2p.purchase_order_lines (warehouse_id);
CREATE INDEX ix_receipt_headers_supplier_id ON p2p.receipt_headers (supplier_id);
CREATE INDEX ix_receipt_headers_warehouse_id ON p2p.receipt_headers (warehouse_id);
CREATE INDEX ix_receipt_lines_purchase_order_line_id ON p2p.receipt_lines (purchase_order_line_id);
CREATE INDEX ix_invoice_supplier_number_date ON p2p.invoice_headers (supplier_id, supplier_invoice_number, invoice_date);
CREATE INDEX ix_invoice_bu_status_due ON p2p.invoice_headers (business_unit_id, status, due_date);
CREATE INDEX ix_invoice_lines_purchase_order_line_id ON p2p.invoice_lines (purchase_order_line_id);
CREATE INDEX ix_invoice_lines_item_id ON p2p.invoice_lines (item_id);
CREATE INDEX ix_payment_headers_supplier_id ON p2p.payment_headers (supplier_id);
CREATE INDEX ix_payment_bu_payment_date ON p2p.payment_headers (business_unit_id, payment_date);
CREATE INDEX ix_allocation_invoice_status_at ON p2p.invoice_payment_allocations (invoice_id, status, allocated_at);
