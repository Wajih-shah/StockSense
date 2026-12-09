"""Low-stock alert creation & auto-resolution.

``evaluate`` must be called INSIDE the caller's transaction while the
(warehouse_id, product_id) inventory row is locked, so alert state is always
consistent with the stock change that triggered it.
"""

from __future__ import annotations

from psycopg import AsyncConnection

ALERT_SELECT = """
SELECT a.id, a.warehouse_id, w.code AS warehouse_code, w.name AS warehouse_name,
       a.product_id, p.sku, p.name AS product_name,
       a.available_qty, (i.on_hand - i.reserved) AS current_available,
       a.threshold, a.is_resolved, a.created_at, a.resolved_at
FROM alerts a
JOIN warehouses w ON w.id = a.warehouse_id
JOIN products p   ON p.id = a.product_id
LEFT JOIN inventory i ON i.warehouse_id = a.warehouse_id AND i.product_id = a.product_id
"""


async def evaluate(conn: AsyncConnection, warehouse_id: int, product_id: int) -> str | None:
    """Open/refresh an alert if available <= threshold, otherwise resolve any open one."""
    cur = await conn.execute(
        """
        SELECT (i.on_hand - i.reserved) AS available, p.low_stock_threshold AS threshold
        FROM inventory i JOIN products p ON p.id = i.product_id
        WHERE i.warehouse_id = %s AND i.product_id = %s
        """,
        (warehouse_id, product_id),
    )
    row = await cur.fetchone()
    if row is None:
        return None

    if row["available"] <= row["threshold"]:
        await conn.execute(
            """
            INSERT INTO alerts (warehouse_id, product_id, available_qty, threshold)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (warehouse_id, product_id) WHERE is_resolved = FALSE
            DO UPDATE SET available_qty = EXCLUDED.available_qty,
                          threshold     = EXCLUDED.threshold
            """,
            (warehouse_id, product_id, row["available"], row["threshold"]),
        )
        return "active"

    cur = await conn.execute(
        """
        UPDATE alerts
        SET is_resolved = TRUE, resolved_at = NOW(), available_qty = %s
        WHERE warehouse_id = %s AND product_id = %s AND is_resolved = FALSE
        """,
        (row["available"], warehouse_id, product_id),
    )
    return "resolved" if cur.rowcount else None


async def list_alerts(
    conn: AsyncConnection,
    status: str = "active",
    warehouse_id: int | None = None,
    limit: int = 200,
) -> list[dict]:
    cur = await conn.execute(
        ALERT_SELECT
        + """
        WHERE (%(status)s::text = 'all'
               OR (%(status)s::text = 'active'   AND a.is_resolved = FALSE)
               OR (%(status)s::text = 'resolved' AND a.is_resolved = TRUE))
          AND (%(wh)s::int IS NULL OR a.warehouse_id = %(wh)s::int)
        ORDER BY a.is_resolved ASC, COALESCE(a.resolved_at, a.created_at) DESC
        LIMIT %(limit)s
        """,
        {"status": status, "wh": warehouse_id, "limit": limit},
    )
    return await cur.fetchall()
