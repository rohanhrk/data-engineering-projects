-- SELECT
--     s.supplier_id,
--     s.supplier_name,
--     po.po_id
-- FROM p2p.suppliers AS s
-- INNER JOIN p2p.purchase_orders AS po
--     ON s.supplier_id = po.supplier_id;

SELECT
    s.supplier_id,
    s.supplier_name,
    po.po_id
FROM p2p.suppliers AS s
LEFT JOIN p2p.purchase_orders AS po
    ON s.supplier_id = po.supplier_id;