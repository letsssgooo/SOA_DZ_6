ALTER TABLE warehouse.orders_by_id
ADD IF NOT EXISTS items_snapshot frozen<list<frozen<order_item>>>;
