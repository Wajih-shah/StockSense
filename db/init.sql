-- =====================================================================
-- StockSense - schema, invariants, indexes and 5-warehouse seed
-- Runs automatically on the FIRST boot of the postgres container
-- (docker-entrypoint-initdb.d). Reset with: docker compose down -v
-- =====================================================================

-- ==========================================
-- 1. CORE TABLES & STRICT DB INVARIANTS
-- ==========================================

CREATE TABLE IF NOT EXISTS warehouses (
    id          SERIAL PRIMARY KEY,
    code        VARCHAR(20) UNIQUE NOT NULL,
    name        VARCHAR(100) NOT NULL,
    city        VARCHAR(100) NOT NULL,
    capacity    INTEGER NOT NULL CHECK (capacity > 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS products (
    id                  SERIAL PRIMARY KEY,
    sku                 VARCHAR(40) UNIQUE NOT NULL,
    name                VARCHAR(150) NOT NULL,
    category            VARCHAR(80) NOT NULL DEFAULT 'General',
    unit_price          NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),
    low_stock_threshold INTEGER NOT NULL DEFAULT 15 CHECK (low_stock_threshold >= 0),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS inventory (
    id           SERIAL PRIMARY KEY,
    warehouse_id INTEGER NOT NULL REFERENCES warehouses(id) ON DELETE CASCADE,
    product_id   INTEGER NOT NULL REFERENCES products(id) ON DELETE CASCADE,
    on_hand      INTEGER NOT NULL DEFAULT 0 CHECK (on_hand >= 0),
    reserved     INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_inventory_wh_prod UNIQUE (warehouse_id, product_id),
    CONSTRAINT chk_no_overselling CHECK (reserved <= on_hand)
);

CREATE TABLE IF NOT EXISTS orders (
    id              SERIAL PRIMARY KEY,
    customer_name   VARCHAR(120) NOT NULL,
    warehouse_id    INTEGER NOT NULL REFERENCES warehouses(id),
    product_id      INTEGER NOT NULL REFERENCES products(id),
    quantity        INTEGER NOT NULL CHECK (quantity > 0),
    status          VARCHAR(20) NOT NULL DEFAULT 'PLACED'
                    CHECK (status IN ('PLACED', 'DELIVERED', 'CANCELLED')),
    idempotency_key VARCHAR(120) UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS transfers (
    id                SERIAL PRIMARY KEY,
    product_id        INTEGER NOT NULL REFERENCES products(id),
    from_warehouse_id INTEGER NOT NULL REFERENCES warehouses(id),
    to_warehouse_id   INTEGER NOT NULL REFERENCES warehouses(id),
    quantity          INTEGER NOT NULL CHECK (quantity > 0),
    status            VARCHAR(20) NOT NULL DEFAULT 'COMPLETED'
                      CHECK (status IN ('COMPLETED', 'FAILED')),
    note              TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_distinct_warehouses CHECK (from_warehouse_id <> to_warehouse_id)
);

CREATE TABLE IF NOT EXISTS stock_movements (
    id             SERIAL PRIMARY KEY,
    warehouse_id   INTEGER NOT NULL REFERENCES warehouses(id),
    product_id     INTEGER NOT NULL REFERENCES products(id),
    movement_type  VARCHAR(20) NOT NULL
                   CHECK (movement_type IN ('IN', 'OUT', 'ADJUSTMENT', 'TRANSFER_IN', 'TRANSFER_OUT')),
    quantity_delta INTEGER NOT NULL CHECK (quantity_delta <> 0),
    reference_id   INTEGER,
    note           TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alerts (
    id            SERIAL PRIMARY KEY,
    warehouse_id  INTEGER NOT NULL REFERENCES warehouses(id),
    product_id    INTEGER NOT NULL REFERENCES products(id),
    available_qty INTEGER NOT NULL,
    threshold     INTEGER NOT NULL,
    is_resolved   BOOLEAN NOT NULL DEFAULT FALSE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at   TIMESTAMPTZ
);

-- ==========================================
-- 2. PERFORMANCE INDEXES
-- ==========================================
CREATE INDEX IF NOT EXISTS idx_inventory_prod ON inventory (product_id, warehouse_id);
CREATE INDEX IF NOT EXISTS idx_orders_status_created ON orders (status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_wh ON orders (warehouse_id);
CREATE INDEX IF NOT EXISTS idx_movements_wh_prod ON stock_movements (warehouse_id, product_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_active ON alerts (is_resolved, warehouse_id);

-- At most ONE open alert per (warehouse, product): enables race-free
-- "INSERT ... ON CONFLICT ... WHERE is_resolved = FALSE DO UPDATE" upserts.
CREATE UNIQUE INDEX IF NOT EXISTS uq_alerts_one_active
    ON alerts (warehouse_id, product_id) WHERE is_resolved = FALSE;

-- ==========================================
-- 3. SEED DATA: 5 WAREHOUSES + VARIED STOCK
-- ==========================================
INSERT INTO warehouses (code, name, city, capacity) VALUES
    ('WH-LHR', 'Lahore Central Hub',     'Lahore',     10000),
    ('WH-KHI', 'Karachi Port Depot',     'Karachi',    15000),
    ('WH-ISB', 'Islamabad North Center', 'Islamabad',   6000),
    ('WH-FSD', 'Faisalabad Regional',    'Faisalabad',  4000),
    ('WH-MUX', 'Multan Express Store',   'Multan',      2500)
ON CONFLICT (code) DO NOTHING;

INSERT INTO products (sku, name, category, unit_price, low_stock_threshold) VALUES
    ('SKU-LAP-01', 'ProBook 14 Laptop',        'Electronics',  950.00, 15),
    ('SKU-MON-02', 'UltraView 27" 4K Monitor', 'Electronics',  320.00, 20),
    ('SKU-KEY-03', 'MechPro Wireless Keyboard','Accessories',   85.00, 25),
    ('SKU-SSD-04', 'NVMe 1TB Enterprise SSD',  'Storage',      110.00, 20),
    ('SKU-RTR-05', 'TriBand Wi-Fi 6E Router',  'Networking',   145.00, 10)
ON CONFLICT (sku) DO NOTHING;

-- Seed varied stock amounts across the 5 warehouses + matching IN movements
WITH initial_stock (wh_code, sku, qty) AS (
    VALUES
        -- Lahore Central (High Volume)
        ('WH-LHR', 'SKU-LAP-01', 120), ('WH-LHR', 'SKU-MON-02', 95),
        ('WH-LHR', 'SKU-KEY-03', 250), ('WH-LHR', 'SKU-SSD-04', 180), ('WH-LHR', 'SKU-RTR-05', 80),
        -- Karachi Port (Bulk Inventory)
        ('WH-KHI', 'SKU-LAP-01', 200), ('WH-KHI', 'SKU-MON-02', 160),
        ('WH-KHI', 'SKU-KEY-03', 400), ('WH-KHI', 'SKU-SSD-04', 300), ('WH-KHI', 'SKU-RTR-05', 140),
        -- Islamabad North (Medium Volume)
        ('WH-ISB', 'SKU-LAP-01', 45),  ('WH-ISB', 'SKU-MON-02', 40),
        ('WH-ISB', 'SKU-KEY-03', 75),  ('WH-ISB', 'SKU-SSD-04', 60),  ('WH-ISB', 'SKU-RTR-05', 30),
        -- Faisalabad Regional (Low Stock - ideal for testing alerts)
        ('WH-FSD', 'SKU-LAP-01', 12),  ('WH-FSD', 'SKU-MON-02', 18),
        ('WH-FSD', 'SKU-KEY-03', 30),  ('WH-FSD', 'SKU-SSD-04', 15),  ('WH-FSD', 'SKU-RTR-05', 8),
        -- Multan Express (Scarce Stock - ideal for 50+ concurrency oversell test)
        ('WH-MUX', 'SKU-LAP-01', 20),  ('WH-MUX', 'SKU-MON-02', 10),
        ('WH-MUX', 'SKU-KEY-03', 15),  ('WH-MUX', 'SKU-SSD-04', 12),  ('WH-MUX', 'SKU-RTR-05', 5)
),
inserted_inv AS (
    INSERT INTO inventory (warehouse_id, product_id, on_hand, reserved)
    SELECT w.id, p.id, s.qty, 0
    FROM initial_stock s
    JOIN warehouses w ON w.code = s.wh_code
    JOIN products p ON p.sku = s.sku
    ON CONFLICT (warehouse_id, product_id) DO NOTHING
    RETURNING warehouse_id, product_id, on_hand
)
INSERT INTO stock_movements (warehouse_id, product_id, movement_type, quantity_delta, note)
SELECT warehouse_id, product_id, 'IN', on_hand, 'Initial warehouse stock seed'
FROM inserted_inv;

-- Generate initial low-stock alerts for any warehouse already at or below threshold
INSERT INTO alerts (warehouse_id, product_id, available_qty, threshold)
SELECT i.warehouse_id, i.product_id, (i.on_hand - i.reserved), p.low_stock_threshold
FROM inventory i
JOIN products p ON p.id = i.product_id
WHERE (i.on_hand - i.reserved) <= p.low_stock_threshold
  AND NOT EXISTS (
      SELECT 1 FROM alerts a
      WHERE a.warehouse_id = i.warehouse_id
        AND a.product_id = i.product_id
        AND a.is_resolved = FALSE
  );
