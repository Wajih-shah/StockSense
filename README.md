# StockSense — Intelligent Multi-Warehouse Inventory Engine

StockSense is a concurrency-safe multi-warehouse inventory backend paired with a **Central Admin Dashboard** built with **FastAPI**, **PostgreSQL 16**, and **psycopg v3 (`AsyncConnectionPool`)**.

It manages real-time stock across **5 regional warehouses** with varied capacities, enforces the full order lifecycle (`PLACED` → `DELIVERED` / `CANCELLED`), prevents overselling under **50–100+ simultaneous order bursts** via pessimistic row-level locks (`SELECT ... FOR UPDATE`) and hard PostgreSQL `CHECK` constraints, executes **deadlock-free bidirectional transfers**, and audits every physical stock change against an **append-only movement ledger**.

---

## 1. System Architecture

```text
+------------------------------------------------------------------------------+
|                                   CLIENTS                                    |
|                                                                              |
|  [Central Admin / Owner Dashboard]        [50+ Concurrent Buyers / Load Test]|
|  - 5-Warehouse Selector & KPIs            - POST /api/orders                 |
|  - Deliver / Cancel / Restock / Transfer  - Header: Idempotency-Key          |
|  - Live Alerts & Concurrency Simulator    - Parallel HTTP bursts             |
+--------------------+---------------------------------------+-----------------+
                     | HTTP / JSON                           | 50+ Parallel HTTP
                     v                                       v
+------------------------------------------------------------------------------+
|                  CONTAINER 1: stocksense-api (Python 3.12)                   |
|                 Uvicorn ASGI (2 Workers) + FastAPI + Static SPA              |
|                                                                              |
|  +------------------------------------------------------------------------+  |
|  | API & Validation Layer: Pydantic v2 Schemas, Error Mapper (409/422)    |  |
|  +-----------------------------------+------------------------------------+  |
|                                      |                                       |
|  +-----------------+ +---------------+--+ +---------------+ +-------------+  |
|  | Order Engine    | | Transfer Service | | Stock Ledger  | | Alert & KPI |  |
|  | (Place/Deliver/ | | (Deadlock-Free   | | (IN / OUT /   | | Aggregator  |  |
|  |  Cancel + Idem) | |  Sorted Locks)   | |  ADJUSTMENT)  | | (Dashboard) |  |
|  +--------+--------+ +--------+---------+ +-------+-------+ +------+------+  |
|           +-------------------+-------------------+----------------+         |
|                               |                                              |
|                  AsyncConnectionPool (psycopg v3, 25 conns/worker)           |
+-------------------------------+----------------------------------------------+
                                | TCP (Internal Docker Network)
                                v
+------------------------------------------------------------------------------+
|                CONTAINER 2: stocksense-db (PostgreSQL 16 Alpine)             |
|                                                                              |
|  - Row-Level Locks: SELECT ... FOR UPDATE (parallel across SKUs/warehouses)  |
|  - Hard DB Invariants: CHECK (reserved <= on_hand), UNIQUE(idempotency_key)  |
|  - Persistent Volume: pgdata:/var/lib/postgresql/data (zero data loss)       |
+------------------------------------------------------------------------------+
```

### Seeded 5-Warehouse Network (`db/init.sql`)
| Code | Warehouse | City | Capacity | Stock Profile |
| --- | --- | --- | ---: | --- |
| `WH-LHR` | Lahore Central Hub | Lahore | 10,000 | High-volume primary hub |
| `WH-KHI` | Karachi Port Depot | Karachi | 15,000 | Bulk import depot |
| `WH-ISB` | Islamabad North Center | Islamabad | 6,000 | Medium-volume regional hub |
| `WH-FSD` | Faisalabad Regional | Faisalabad | 4,000 | Low-stock depot (triggers proactive alerts) |
| `WH-MUX` | Multan Express Store | Multan | 2,500 | Scarce stock (20 laptops — ideal for 60-buyer burst) |

---

## 2. Quick Start (Docker Compose)

```bash
# 1. Build & start PostgreSQL 16 + FastAPI + Central Admin Dashboard
docker compose up --build -d

# 2. Open in browser
#    Central Admin Dashboard : http://localhost:8000/
#    Interactive Swagger UI  : http://localhost:8000/docs
#    Health & Ledger Audit   : http://localhost:8000/api/health

# 3. Run automated lifecycle tests & concurrency/deadlock stress suite
docker compose exec api pytest -v
docker compose exec api python tests/stress_test.py

# 4. (Optional) Generate realistic synthetic data with Faker
docker compose exec api python scripts/seed_faker.py --warehouses 2 --products 12 --orders 60 --seed 42

# 5. Reset cleanly back to fresh 5-warehouse seed data
docker compose down -v && docker compose up --build -d
```

### Cloud Deployment (Render / Railway / Fly.io + Supabase / Neon)
Point `DATABASE_URL` at any managed PostgreSQL 16 instance (apply `db/init.sql` once). If connecting behind a transaction-mode pooler (e.g., PgBouncer / Supabase port `6543`), set `DB_DISABLE_PREPARE=true`.

---

## 3. REST API Contract

| Method | Endpoint | Purpose | Key Responses |
| --- | --- | --- | --- |
| `GET` | `/` | Central Admin Dashboard SPA | `200 HTML` |
| `GET` | `/api/health` | Liveness + DB status + full ledger reconciliation audit | `200`, `503` |
| `GET` | `/api/dashboard/summary` | Global & per-warehouse KPIs, inventory, open alerts | `200` |
| `GET` / `POST` | `/api/warehouses` | List warehouses with stock stats or add a new warehouse | `200`, `201`, `409` |
| `GET` / `POST` | `/api/products` | List SKUs with network totals or create a SKU | `200`, `201`, `409` |
| `GET` | `/api/inventory` | Filter stock by `warehouse_id`, `product_id`, `low_stock_only` | `200` |
| `GET` / `POST` | `/api/movements` | Audit ledger or record `IN`, `OUT`, `ADJUSTMENT` | `200`, `201`, `409` |
| `POST` | `/api/orders` | Place order & reserve stock (`Idempotency-Key` header; optional `warehouse_id` for auto-routing) | `201`, `200`, `409` |
| `GET` | `/api/orders` | List orders filtered by `status` or `warehouse_id` | `200` |
| `POST` | `/api/orders/{id}/deliver` | `PLACED` → `DELIVERED` (deducts `on_hand` & `reserved`, logs `OUT`) | `200`, `409` |
| `POST` | `/api/orders/{id}/cancel` | `PLACED` → `CANCELLED` (releases `reserved`, resolves alerts) | `200`, `409` |
| `GET` / `POST` | `/api/transfers` | Deadlock-free atomic warehouse-to-warehouse transfer | `200`, `201`, `409`, `422` |
| `GET` | `/api/alerts` | Filter `active`, `resolved`, or `all` low-stock alerts | `200` |
| `POST` | `/api/simulate/concurrency` | Fire `N` simultaneous orders at one SKU/warehouse & report proof | `200` |

---

## 4. cURL Examples

```bash
# Place an idempotent order (auto-routed to warehouse with highest available stock)
curl -i -X POST http://localhost:8000/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-demo-001" \
  -d '{"customer_name": "Ali Raza", "product_id": 1, "quantity": 2}'

# Deliver order #1 (deducts on_hand & reserved, appends OUT movement)
curl -X POST http://localhost:8000/api/orders/1/deliver

# Atomic transfer: 25 laptops from Karachi Port (id=2) -> Multan Express (id=5)
curl -X POST http://localhost:8000/api/transfers \
  -H "Content-Type: application/json" \
  -d '{"product_id": 1, "from_warehouse_id": 2, "to_warehouse_id": 5, "quantity": 25, "note": "Rebalance Multan"}'

# Live 60-buyer concurrency proof against Multan Express (20 units available)
curl -X POST http://localhost:8000/api/simulate/concurrency \
  -H "Content-Type: application/json" \
  -d '{"concurrent_requests": 60, "quantity": 1, "reset_available_to": 20, "release_after": true}'

# Verify 100% ledger reconciliation (inventory.on_hand == SUM(stock_movements.quantity_delta))
curl http://localhost:8000/api/health
```

---

## 5. Repository Layout

```text
.
├── app/
│   ├── main.py              # FastAPI app, lifespan DB pool, error handlers, static SPA mount
│   ├── config.py            # Environment settings (DATABASE_URL, pool sizing)
│   ├── db.py                # psycopg v3 AsyncConnectionPool
│   ├── errors.py            # Domain exceptions mapped to HTTP 404 / 409 / 422
│   ├── schemas.py           # Pydantic v2 request & response DTOs
│   ├── services/
│   │   ├── catalog.py       # Warehouses, products, inventory & dashboard KPI aggregator
│   │   ├── movements.py     # IN / OUT / ADJUSTMENT + ledger reconciliation check
│   │   ├── orders.py        # Row-locked placement, idempotency, deliver, cancel, simulator
│   │   ├── transfers.py     # Deterministic sorted-lock inter-warehouse transfers
│   │   └── alerts.py        # Low-stock alert upsert & auto-resolution
│   ├── routers/
│   │   ├── dashboard.py     # /api/health, /api/dashboard/summary, /api/simulate/concurrency
│   │   ├── inventory.py     # /api/warehouses, /api/products, /api/inventory, /api/movements
│   │   ├── orders.py        # /api/orders, /deliver, /cancel
│   │   └── transfers.py     # /api/transfers, /api/alerts
│   └── static/
│       └── index.html       # Central Admin Dashboard (Tailwind CSS + Vanilla JS)
├── db/
│   └── init.sql             # Schema, CHECK constraints, indexes & 5-warehouse seed
├── tests/
│   ├── test_lifecycle.py    # Pytest suite: lifecycle, alerts, transfers, idempotency
│   └── stress_test.py       # 60 & 100-buyer bursts, idempotent race, bidirectional deadlock test
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── pytest.ini
└── .env.example
```
