CREATE TYPE IF NOT EXISTS warehouse.order_item (
    product_id text,
    zone_id text,
    quantity int
);

CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    order_id text PRIMARY KEY,
    status text
);
