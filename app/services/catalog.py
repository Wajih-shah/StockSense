"""Warehouses, products, inventory queries and dashboard KPI aggregation."""

from __future__ import annotations

from psycopg import AsyncConnection, errors as pg_errors

from app.errors import DuplicateError
from app.schemas import ProductCreate, WarehouseCreate
from app.services import alerts, movements

WAREHOUSE_STATS_SQL = """
SELECT w.id, w.code, w.name, w.city, w.capacity, w.created_at,
       COALESCE(SUM(i.on_hand), 0)::int                 AS on_hand,
       COALESCE(SUM(i.reserved), 0)::int                AS reserved,
       COALESCE(SUM(i.on_hand - i.reserved), 0)::int    AS available,
       COUNT(i.id)::int                                 AS sku_count,
       COALESCE(SUM(i.on_hand * p.unit_price), 0)::float8 AS stock_value,
       ROUND(100.0 * COALESCE(SUM(i.on_hand), 0) / w.capacity, 2)::float8 AS utilization_pct
FROM warehouses w
LEFT JOIN inventory i ON i.warehouse_id = w.id
LEFT JOIN products p  ON p.id = i.product_id
{where}
GROUP BY w.id
ORDER BY w.id
"""

PRODUCT_STATS_SQL = """
SELECT p.id, p.sku, p.name, p.category, p.unit_price::float8 AS unit_price,
       p.low_stock_threshold, p.created_at,
       COALESCE(SUM(i.on_hand), 0)::int              AS total_on_hand,
       COALESCE(SUM(i.reserved), 0)::int             AS total_reserved,
       COALESCE(SUM(i.on_hand - i.reserved), 0)::int AS total_available
FROM products p
LEFT JOIN inventory i ON i.product_id = p.id
{where}
GROUP BY p.id
ORDER BY p.id
"""

INVENTORY_SQL = """
SELECT i.id, i.warehouse_id, w.code AS warehouse_code, w.name AS warehouse_name,
       i.product_id, p.sku, p.name AS product_name, p.category,
       p.unit_price::float8 AS unit_price,
       i.on_hand, i.reserved, (i.on_hand - i.reserved) AS available,
       p.low_stock_threshold,
       ((i.on_hand - i.reserved) <= p.low_stock_threshold) AS is_low_stock,
       i.updated_at
FROM inventory i
JOIN warehouses w ON w.id = i.warehouse_id
JOIN products p   ON p.id = i.product_id
WHERE (%(wh)s::int IS NULL OR i.warehouse_id = %(wh)s::int)
  AND (%(prod)s::int IS NULL OR i.product_id = %(prod)s::int)
  AND (NOT %(low)s::bool OR (i.on_hand - i.reserved) <= p.low_stock_threshold)
ORDER BY i.warehouse_id, p.sku
"""


# ------------------------------ warehouses -------------------------------- #
async def list_warehouses(conn: AsyncConnection) -> list[dict]:
    cur = await conn.execute(WAREHOUSE_STATS_SQL.format(where=""))
    return await cur.fetchall()


async def create_warehouse(conn: AsyncConnection, data: WarehouseCreate) -> dict:
    try:
        cur = await conn.execute(
            "INSERT INTO warehouses (code, name, city, capacity) VALUES (%s, %s, %s, %s) RETURNING id",
            (data.code.upper(), data.name, data.city, data.capacity),
        )
    except pg_errors.UniqueViolation:
        raise DuplicateError(f"Warehouse code '{data.code.upper()}' already exists")
    new_id = (await cur.fetchone())["id"]
    cur = await conn.execute(WAREHOUSE_STATS_SQL.format(where="WHERE w.id = %s"), (new_id,))
    return await cur.fetchone()


# ------------------------------- products --------------------------------- #
async def list_products(conn: AsyncConnection) -> list[dict]:
    cur = await conn.execute(PRODUCT_STATS_SQL.format(where=""))
    return await cur.fetchall()


async def create_product(conn: AsyncConnection, data: ProductCreate) -> dict:
    try:
        cur = await conn.execute(
            """
            INSERT INTO products (sku, name, category, unit_price, low_stock_threshold)
            VALUES (%s, %s, %s, %s, %s) RETURNING id
            """,
            (data.sku.upper(), data.name, data.category, data.unit_price, data.low_stock_threshold),
        )
    except pg_errors.UniqueViolation:
        raise DuplicateError(f"SKU '{data.sku.upper()}' already exists")
    new_id = (await cur.fetchone())["id"]
    cur = await conn.execute(PRODUCT_STATS_SQL.format(where="WHERE p.id = %s"), (new_id,))
    return await cur.fetchone()


# ------------------------------- inventory -------------------------------- #
async def list_inventory(
    conn: AsyncConnection,
    warehouse_id: int | None = None,
    product_id: int | None = None,
    low_stock_only: bool = False,
) -> list[dict]:
    cur = await conn.execute(
        INVENTORY_SQL, {"wh": warehouse_id, "prod": product_id, "low": low_stock_only}
    )
    return await cur.fetchall()


# ------------------------------- dashboard -------------------------------- #
async def dashboard_summary(conn: AsyncConnection) -> dict:
    warehouses = await list_warehouses(conn)

    cur = await conn.execute(
        """
        SELECT warehouse_id, status, COUNT(*)::int AS n, COALESCE(SUM(quantity), 0)::int AS qty
        FROM orders GROUP BY warehouse_id, status
        """
    )
    order_rows = await cur.fetchall()

    cur = await conn.execute(
        "SELECT warehouse_id, COUNT(*)::int AS n FROM alerts WHERE is_resolved = FALSE GROUP BY warehouse_id"
    )
    alert_counts = {r["warehouse_id"]: r["n"] for r in await cur.fetchall()}

    inventory = await list_inventory(conn)
    active_alerts = await alerts.list_alerts(conn, status="active", limit=100)
    ledger = await movements.reconcile(conn)

    per_wh_orders: dict[int, dict] = {}
    for r in order_rows:
        bucket = per_wh_orders.setdefault(r["warehouse_id"], {"PLACED": 0, "DELIVERED": 0, "CANCELLED": 0})
        bucket[r["status"]] = r["n"]

    low_by_wh: dict[int, int] = {}
    for item in inventory:
        if item["is_low_stock"]:
            low_by_wh[item["warehouse_id"]] = low_by_wh.get(item["warehouse_id"], 0) + 1

    for w in warehouses:
        o = per_wh_orders.get(w["id"], {"PLACED": 0, "DELIVERED": 0, "CANCELLED": 0})
        w["orders"] = {"placed": o["PLACED"], "delivered": o["DELIVERED"], "cancelled": o["CANCELLED"]}
        w["open_alerts"] = alert_counts.get(w["id"], 0)
        w["low_stock_skus"] = low_by_wh.get(w["id"], 0)

    totals = {
        "warehouses": len(warehouses),
        "products": len({i["product_id"] for i in inventory}),
        "on_hand": sum(w["on_hand"] for w in warehouses),
        "reserved": sum(w["reserved"] for w in warehouses),
        "available": sum(w["available"] for w in warehouses),
        "stock_value": round(sum(w["stock_value"] for w in warehouses), 2),
        "active_orders": sum(w["orders"]["placed"] for w in warehouses),
        "delivered_orders": sum(w["orders"]["delivered"] for w in warehouses),
        "cancelled_orders": sum(w["orders"]["cancelled"] for w in warehouses),
        "open_alerts": sum(alert_counts.values()),
    }

    return {
        "totals": totals,
        "ledger": ledger,
        "warehouses": warehouses,
        "inventory": inventory,
        "alerts": active_alerts,
    }
