-- SELECT *
-- FROM p2p.purchase_orders
-- WHERE total_amount > 40000;

SELECT 
* 
FROM p2p.purchase_orders po 
INNER JOIN p2p.suppliers s 
ON po.supplier_id = s.supplier_id
WHERE po.total_amount > 60000 and s.supplier_id = 1;


SELECT
*
FROM p2p.purchase_orders
WHERE total_amount < 60000;

SELECT supplier_id, avg(total_amount) as avg_total_amount
FROM p2p.purchase_orders
GROUP BY supplier_id;

SELECT supplier_id
FROM p2p.purchase_orders
GROUP BY supplier_id
HAVING COUNT(po_id) > 1;