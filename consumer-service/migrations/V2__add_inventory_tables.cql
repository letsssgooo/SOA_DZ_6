ALTER TABLE warehouse.inventory_by_product_zone
ADD IF NOT EXISTS reserved_quantity int;

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity int,
    reserved_quantity int,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text PRIMARY KEY,
    total_available bigint,
    total_reserved bigint
);
