INSERT INTO p2p.purchase_order_headers (
    po_id,
    supplier_id,
    order_date,
    total_amount,
    status
)
SELECT
    po_id,
    supplier_id,
    order_date,
    total_amount,
    status
FROM p2p.purchase_orders;

