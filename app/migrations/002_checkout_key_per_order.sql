-- transition() stores a checkout's final answer knowing only the order_id, so it finds
-- the key row by resource_id. UNIQUE also enforces one checkout key per order.
CREATE UNIQUE INDEX idempotency_keys_checkout_order ON idempotency_keys (resource_id)
    WHERE endpoint = 'checkout';
