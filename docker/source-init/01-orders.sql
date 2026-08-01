-- Source system-of-record table.
CREATE TABLE orders (
    order_id         varchar(50)  NOT NULL PRIMARY KEY,
    user_id          varchar(50)  NOT NULL,
    vendor_id        varchar(50)  NOT NULL,
    order_created_at timestamp    NOT NULL,
    status           varchar(50)  NOT NULL,
    updated_at       timestamp    NOT NULL DEFAULT now()
);

-- REPLICA IDENTITY FULL makes UPDATE/DELETE events carry the full old row, so
-- deletes (and any row-filtered routing) resolve correctly downstream.
ALTER TABLE orders REPLICA IDENTITY FULL;

-- Keep updated_at fresh on every write (so it mirrors a real source).
CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_orders_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

-- Seed rows so the initial snapshot has something to copy.
INSERT INTO orders (order_id, user_id, vendor_id, order_created_at, status) VALUES
    ('ORD-1', 'USR-1', 'VENDOR-A', '2026-01-01 10:00:00', 'CREATED'),
    ('ORD-2', 'USR-2', 'VENDOR-A', '2026-01-01 11:00:00', 'CREATED'),
    ('ORD-3', 'USR-3', 'VENDOR-B', '2026-01-01 12:00:00', 'CREATED');
