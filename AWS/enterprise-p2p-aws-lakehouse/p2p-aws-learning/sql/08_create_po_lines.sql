CREATE TABLE p2p.purchase_order_lines (
    po_line_id INTEGER PRIMARY KEY,
    po_id INTEGER NOT NULL,
    line_number INTEGER NOT NULL CHECK (line_number > 0),
    item_name VARCHAR(100) NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(12,2) NOT NULL CHECK (unit_price > 0),
    FOREIGN KEY (po_id)
        REFERENCES p2p.purchase_order_headers(po_id),
    UNIQUE (po_id, line_number)
);