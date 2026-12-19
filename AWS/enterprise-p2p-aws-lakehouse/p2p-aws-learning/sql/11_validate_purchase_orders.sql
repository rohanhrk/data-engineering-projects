-- Check 1: Calculate the total purchase order header value
SELECT
    SUM(total_amount) AS header_total
FROM p2p.purchase_order_headers;

-- Check 2: Inspect header-to-line JOIN behaviour
SELECT
    ph.po_id,
    ph.total_amount AS header_amount,
    pl.line_number,
    pl.item_name,
    pl.quantity * pl.unit_price AS line_amount
FROM p2p.purchase_order_headers ph
INNER JOIN p2p.purchase_order_lines pl
    ON ph.po_id = pl.po_id
ORDER BY ph.po_id, pl.line_number;

-- Check 3: Demonstrate incorrect financial aggregation
SELECT
    SUM(ph.total_amount) AS incorrect_total
FROM p2p.purchase_order_headers ph
INNER JOIN p2p.purchase_order_lines pl
    ON ph.po_id = pl.po_id;