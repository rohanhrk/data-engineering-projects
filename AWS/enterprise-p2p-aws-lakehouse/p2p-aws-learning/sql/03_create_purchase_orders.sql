CREATE TABLE p2p.purchase_orders (
    po_id INTEGER PRIMARY KEY,
    supplier_id INTEGER NOT NULL,
    order_date DATE NOT NULL,
    total_amount NUMERIC(12,2) CHECK (total_amount > 0) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'DRAFT',
    FOREIGN KEY (supplier_id)
        REFERENCES p2p.suppliers(supplier_id)
);

