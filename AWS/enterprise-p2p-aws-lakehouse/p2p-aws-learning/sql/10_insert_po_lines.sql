
INSERT INTO p2p.purchase_order_lines (
    po_line_id,
    po_id,
    line_number,
    item_name,
    quantity,
    unit_price
)
VALUES
    (1001, 100, 1, 'Laptop', 1, 35000.00),
    (1002, 100, 2, 'Monitor', 2, 5000.00),
    (1003, 100, 3, 'Keyboard', 5, 1000.00),
    (1004, 102, 1, 'Desktop', 2, 30000.00),
    (1005, 102, 2, 'Printer', 1, 15000.00),
    (1006, 103, 1, 'Monitor', 3, 5000.00),
    (1007, 103, 2, 'UPS', 2, 5000.00);


po_line_id defines unique id for each line item in purchase order also known as surrogate key
po_id defines referencial key create relation ship between purchase_order_headers and purchase_order_lines table
line_number defines line number inside one purchase order 

a purchase order can have multiple line items and each line item will have unique line number inside one purchase order

two different purchase orders can have same line number but inside one purchase order line number should be unique

unit_price can be decimal value and quanity can not be decimal value so we have defined unit_price as NUMERIC(12,2) and quantity as INTEGER

grain would be one line item in one purchase order and expected output of this table would be 7 rows as we have inserted 7 line items in purchase order lines table


SELECT
*
FROM p2p.purchase_order_lines
WHERE quantity > 2

SELECT
    item_name,
    quantity * unit_price AS total_line_amount
FROM p2p.purchase_order_lines
WHERE unit_price > 20000

SELECT
    po_id,
    COUNT(*) AS total_ordered_quantity
FROM p2p.purchase_order_lines
GROUP BY po_id

SELECT 
    s.supplier_id,
    s.supplier_name,
    SUM(pl.quantity * pl.unit_price) AS total_ordered_amount
FROM p2p.purchase_order_lines pl
INNER JOIN p2p.purchase_order_headers ph
    ON purchase_order_lines.po_id = purchase_order_headers.po_id
INNER JOIN p2p.suppliers s
    ON purchase_order_headers.supplier_id = suppliers.supplier_id
GROUP BY s.supplier_id, s.supplier_name
