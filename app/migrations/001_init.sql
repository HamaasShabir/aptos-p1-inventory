-- Saga steps. orders.status is always equal to the saga step, so both use this type.
CREATE DOMAIN saga_step AS text CHECK (VALUE IN (
    -- non-terminal
    'RESERVED', 'PAYMENT_PENDING', 'PAYMENT_UNKNOWN', 'PAID', 'REFUNDING',
    -- terminal
    'CONFIRMED', 'PAYMENT_DECLINED', 'PAYMENT_FAILED', 'FAILED_REFUNDED', 'MANUAL_REVIEW'
));

CREATE TABLE nodes (
    id   text   PRIMARY KEY,
    kind text   NOT NULL CHECK (kind IN ('WAREHOUSE', 'STORE')),
    lat  float8 NOT NULL,
    lon  float8 NOT NULL
);

CREATE TABLE skus (
    id          text   PRIMARY KEY,
    price_minor bigint NOT NULL CHECK (price_minor >= 0)
);

CREATE TABLE stock_meta (
    sku              text     NOT NULL,
    node_id          text     NOT NULL,
    safety_stock     int      NOT NULL CHECK (safety_stock >= 0),
    initial_sellable int      NOT NULL CHECK (initial_sellable >= 0),
    shard_count      smallint NOT NULL DEFAULT 1,
    PRIMARY KEY (sku, node_id)
);

-- Sellable stock only. Safety stock is never placed in a bucket.
CREATE TABLE stock_buckets (
    sku       text     NOT NULL,
    node_id   text     NOT NULL,
    shard     smallint NOT NULL,
    available int      NOT NULL CHECK (available >= 0),
    reserved  int      NOT NULL CHECK (reserved >= 0),
    sold      int      NOT NULL CHECK (sold >= 0),
    PRIMARY KEY (sku, node_id, shard)
);

CREATE TABLE reservations (
    id         uuid        PRIMARY KEY,
    cart_id    text        NOT NULL,
    status     text        NOT NULL
               CHECK (status IN ('HELD', 'IN_CHECKOUT', 'CONSUMED', 'RELEASED', 'EXPIRED')),
    ship_lat   float8      NOT NULL,
    ship_lon   float8      NOT NULL,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX reservations_held_expiry ON reservations (expires_at) WHERE status = 'HELD';

CREATE TABLE reservation_lines (
    reservation_id uuid     NOT NULL,
    sku            text     NOT NULL,
    node_id        text     NOT NULL,
    shard          smallint NOT NULL,
    qty            int      NOT NULL CHECK (qty > 0),
    PRIMARY KEY (reservation_id, sku, node_id, shard)
);

CREATE TABLE orders (
    id             uuid        PRIMARY KEY,
    reservation_id uuid        NOT NULL UNIQUE,
    status         saga_step   NOT NULL,
    amount_minor   bigint      NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE sagas (
    order_id             uuid        PRIMARY KEY,
    step                 saga_step   NOT NULL,
    owner                text,                 -- NULL = parked
    lease_until          timestamptz NOT NULL,
    attempts             int         NOT NULL DEFAULT 0,
    first_psp_attempt_at timestamptz,
    last_error           text,
    updated_at           timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX sagas_open_lease ON sagas (lease_until)
    WHERE step NOT IN ('CONFIRMED', 'PAYMENT_DECLINED', 'PAYMENT_FAILED', 'FAILED_REFUNDED', 'MANUAL_REVIEW');

CREATE TABLE saga_log (
    id        bigserial   PRIMARY KEY,
    order_id  uuid        NOT NULL,
    from_step saga_step,
    to_step   saga_step   NOT NULL,
    actor     text        NOT NULL,
    at        timestamptz NOT NULL DEFAULT now(),
    detail    jsonb
);
CREATE INDEX saga_log_order ON saga_log (order_id);

CREATE TABLE shipments (
    id       uuid PRIMARY KEY,
    order_id uuid NOT NULL,
    node_id  text NOT NULL
);
CREATE INDEX shipments_order ON shipments (order_id);

CREATE TABLE shipment_lines (
    shipment_id uuid NOT NULL,
    sku         text NOT NULL,
    qty         int  NOT NULL
);
CREATE INDEX shipment_lines_shipment ON shipment_lines (shipment_id);

CREATE TABLE allocation_decisions (
    reservation_id uuid  PRIMARY KEY,
    chosen         jsonb NOT NULL,
    rejected       jsonb NOT NULL,
    greedy         jsonb NOT NULL,
    search         jsonb NOT NULL
);

CREATE TABLE idempotency_keys (
    endpoint      text        NOT NULL,
    key           text        NOT NULL,
    request_hash  text        NOT NULL,
    status        text        NOT NULL CHECK (status IN ('IN_PROGRESS', 'DONE')),
    response_code int,
    response_body jsonb,
    resource_id   uuid,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (endpoint, key)
);
