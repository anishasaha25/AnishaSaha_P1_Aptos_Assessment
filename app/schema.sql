-- Schema for the inventory reservation & checkout engine.
-- Applied on startup by every replica under an advisory lock (see db.migrate).
-- Everything is IF NOT EXISTS so it is safe to run repeatedly.

CREATE TABLE IF NOT EXISTS nodes (
    id    TEXT PRIMARY KEY,
    kind  TEXT NOT NULL CHECK (kind IN ('WAREHOUSE', 'STORE')),
    x_km  DOUBLE PRECISION NOT NULL,
    y_km  DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS skus (
    sku          TEXT PRIMARY KEY,
    price_minor  BIGINT NOT NULL CHECK (price_minor >= 0)
);

-- One row per (sku, node). This is the only place stock lives.
-- The two named CHECK constraints are the last line of defence: even a bug in
-- application code cannot commit an oversell or dig into safety stock, because
-- Postgres rejects the transaction.
CREATE TABLE IF NOT EXISTS stock (
    sku           TEXT NOT NULL REFERENCES skus (sku),
    node_id       TEXT NOT NULL REFERENCES nodes (id),
    initial       INT  NOT NULL CHECK (initial >= 0),
    available     INT  NOT NULL,
    reserved      INT  NOT NULL CHECK (reserved >= 0),
    sold          INT  NOT NULL CHECK (sold >= 0),
    safety_stock  INT  NOT NULL DEFAULT 0 CHECK (safety_stock >= 0),
    PRIMARY KEY (sku, node_id),
    CONSTRAINT stock_conservation CHECK (available + reserved + sold = initial),
    CONSTRAINT stock_safety       CHECK (reserved + sold <= GREATEST(initial - safety_stock, 0))
);

CREATE TABLE IF NOT EXISTS reservations (
    id           UUID PRIMARY KEY,
    status       TEXT NOT NULL CHECK (status IN ('ACTIVE', 'CHECKING_OUT', 'CONSUMED', 'RELEASED', 'EXPIRED')),
    customer_x   DOUBLE PRECISION NOT NULL,
    customer_y   DOUBLE PRECISION NOT NULL,
    expires_at   TIMESTAMPTZ NOT NULL,
    alloc_input  JSONB NOT NULL,          -- exact optimiser input, so "why this node" can be replayed later
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS reservations_active_by_expiry
    ON reservations (expires_at) WHERE status = 'ACTIVE';

-- Holds are node-level: the units are set aside at a specific node.
CREATE TABLE IF NOT EXISTS reservation_lines (
    reservation_id  UUID NOT NULL REFERENCES reservations (id),
    sku             TEXT NOT NULL,
    node_id         TEXT NOT NULL,
    qty             INT  NOT NULL CHECK (qty > 0),
    PRIMARY KEY (reservation_id, sku, node_id),
    FOREIGN KEY (sku, node_id) REFERENCES stock (sku, node_id)
);

-- The checkout saga. `state` is the persisted saga step; lease_* say which
-- replica is currently driving it. A replica that dies simply stops renewing
-- its lease and another replica's resumer takes over.
CREATE TABLE IF NOT EXISTS orders (
    id               UUID PRIMARY KEY,
    reservation_id   UUID NOT NULL UNIQUE REFERENCES reservations (id),
    state            TEXT NOT NULL CHECK (state IN (
                        'RESERVATION_CONFIRMED', 'PAYMENT_PENDING', 'PAYMENT_UNKNOWN', 'PAID',
                        'ALLOCATED', 'CONFIRMED', 'PAYMENT_DECLINED', 'PAYMENT_FAILED')),
    amount_minor     BIGINT NOT NULL CHECK (amount_minor >= 0),
    idempotency_key  TEXT NOT NULL,
    lease_owner      TEXT NOT NULL,
    lease_until      TIMESTAMPTZ NOT NULL,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempts         INT NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_open_by_lease
    ON orders (lease_until)
    WHERE state NOT IN ('CONFIRMED', 'PAYMENT_DECLINED', 'PAYMENT_FAILED');

CREATE TABLE IF NOT EXISTS shipments (
    order_id  UUID NOT NULL REFERENCES orders (id),
    node_id   TEXT NOT NULL,
    sku       TEXT NOT NULL,
    qty       INT  NOT NULL CHECK (qty > 0),
    PRIMARY KEY (order_id, node_id, sku)
);

-- Append-only saga log: every state transition, who made it, and why.
CREATE TABLE IF NOT EXISTS order_events (
    id          BIGSERIAL PRIMARY KEY,
    order_id    UUID NOT NULL,
    from_state  TEXT,
    to_state    TEXT NOT NULL,
    replica     TEXT NOT NULL,
    detail      JSONB,
    at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS order_events_by_order ON order_events (order_id, id);

-- Idempotency: one row per (endpoint, key). The stored response is returned
-- byte-for-byte on every replay.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    endpoint       TEXT NOT NULL,
    key            TEXT NOT NULL,
    request_hash   TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'DONE')),
    resource_id    UUID,
    response_code  INT,
    response_body  TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at   TIMESTAMPTZ,
    PRIMARY KEY (endpoint, key)
);
