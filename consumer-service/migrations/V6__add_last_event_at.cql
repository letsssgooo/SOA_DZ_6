ALTER TABLE warehouse.inventory_by_product_zone
ADD IF NOT EXISTS last_event_at timestamp;

ALTER TABLE warehouse.orders_by_id
ADD IF NOT EXISTS last_event_at timestamp;
