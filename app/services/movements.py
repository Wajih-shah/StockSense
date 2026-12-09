"""Stock ledger: IN / OUT / ADJUSTMENT movements + ledger reconciliation audit."""

from __future__ import annotations

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from app.errors import InsufficientStockError, NotFoundError
from app.schemas import MovementCreate
from app.services import alerts

MOVEMENT_SELECT = """
SELECT m.id, m.warehouse_id, w.code AS warehouse_code, m.product_id, p.sku,
       p.name AS product_name, m.movement_type, m.quantity_delta,
       m.reference_id, m.note, m.created_at
FROM stock_movements m
JOIN warehouses w ON w.id = m.warehouse_id
JOIN products p   ON p.id = m.product_id
"""


async def _assert_refs(conn: AsyncConnection, warehouse_id: int, product_id: int) -> None:
    cur = await conn.execute(
        """
        SELECT EXISTS (SELECT 1 FROM warehouses WHERE id = %s) AS wh,
               EXISTS (SELECT 1 FROM products   WHERE id = %s) AS prod
        """,
        (warehouse_id, product_id),
    )
    row = await cur.fetchone()
    if not row["wh"]:
        raise NotFoundError(f"Warehouse {warehouse_id} not found")
    if not row["prod"]:
        raise NotFoundError(f"Product {product_id} not found")


async def record_movement(pool: AsyncConnectionPool, data: MovementCreate) -> dict:
    async with pool.connection() as conn:
        await _assert_refs(conn, data.warehouse_id, data.product_id)
        async with conn.transaction():
            # Incoming stock may open a brand-new (warehouse, product) slot.
            if data.delta > 0:
                await conn.execute(
                    """
                    INSERT INTO inventory (warehouse_id, product_id, on_hand, reserved)
                    VALUES (%s, %s, 0, 0) ON CONFLICT (warehouse_id, product_id) DO NOTHING
                    """,
                    (data.warehouse_id, data.product_id),
                )

            cur = await conn.execute(
                """
                SELECT on_hand, reserved FROM inventory
                WHERE warehouse_id = %s AND product_id = %s
                FOR UPDATE
                """,
                (data.warehouse_id, data.product_id),
            )
            inv = await cur.fetchone()
            if inv is None:
                raise NotFoundError(
                    "Product is not stocked in this warehouse; record an IN movement first",
                    warehouse_id=data.warehouse_id, product_id=data.product_id,
                )

            new_on_hand = inv["on_hand"] + data.delta
            if new_on_hand < inv["reserved"]:
                raise InsufficientStockError(
                    f"{data.movement_type} of {abs(data.delta)} would leave on_hand={new_on_hand} "
                    f"below reserved={inv['reserved']} (available={inv['on_hand'] - inv['reserved']})",
                    available=inv["on_hand"] - inv["reserved"],
                )

            await conn.execute(
                """
                UPDATE inventory SET on_hand = on_hand + %s, updated_at = NOW()
                WHERE warehouse_id = %s AND product_id = %s
                """,
                (data.delta, data.warehouse_id, data.product_id),
            )
            cur = await conn.execute(
                """
                INSERT INTO stock_movements (warehouse_id, product_id, movement_type, quantity_delta, note)
                VALUES (%s, %s, %s, %s, %s) RETURNING id
                """,
                (data.warehouse_id, data.product_id, data.movement_type, data.delta, data.note),
            )
            movement_id = (await cur.fetchone())["id"]
            await alerts.evaluate(conn, data.warehouse_id, data.product_id)

            cur = await conn.execute(MOVEMENT_SELECT + " WHERE m.id = %s", (movement_id,))
            return await cur.fetchone()


async def list_movements(
    conn: AsyncConnection,
    warehouse_id: int | None = None,
    product_id: int | None = None,
    movement_type: str | None = None,
    limit: int = 200,
) -> list[dict]:
    cur = await conn.execute(
        MOVEMENT_SELECT
        + """
        WHERE (%(wh)s::int IS NULL OR m.warehouse_id = %(wh)s::int)
          AND (%(prod)s::int IS NULL OR m.product_id = %(prod)s::int)
          AND (%(mt)s::text IS NULL OR m.movement_type = %(mt)s::text)
        ORDER BY m.created_at DESC, m.id DESC
        LIMIT %(limit)s
        """,
        {"wh": warehouse_id, "prod": product_id, "mt": movement_type, "limit": limit},
    )
    return await cur.fetchall()


async def reconcile(conn: AsyncConnection) -> dict:
    """Audit: for every (warehouse, product), on_hand == SUM(ledger deltas) and
    reserved == SUM(quantity of PLACED orders)."""
    cur = await conn.execute(
        """
        WITH ledger AS (
            SELECT warehouse_id, product_id, SUM(quantity_delta)::int AS ledger_total
            FROM stock_movements GROUP BY warehouse_id, product_id
        ),
        open_orders AS (
            SELECT warehouse_id, product_id, SUM(quantity)::int AS placed_qty
            FROM orders WHERE status = 'PLACED' GROUP BY warehouse_id, product_id
        ),
        pairs AS (
            SELECT warehouse_id, product_id FROM inventory
            UNION SELECT warehouse_id, product_id FROM ledger
        )
        SELECT pr.warehouse_id, pr.product_id,
               COALESCE(i.on_hand, 0)      AS on_hand,
               COALESCE(l.ledger_total, 0) AS ledger_total,
               COALESCE(i.reserved, 0)     AS reserved,
               COALESCE(o.placed_qty, 0)   AS placed_qty
        FROM pairs pr
        LEFT JOIN inventory i   USING (warehouse_id, product_id)
        LEFT JOIN ledger l      USING (warehouse_id, product_id)
        LEFT JOIN open_orders o USING (warehouse_id, product_id)
        ORDER BY pr.warehouse_id, pr.product_id
        """
    )
    rows = await cur.fetchall()
    ledger_bad = [r for r in rows if r["on_hand"] != r["ledger_total"]]
    reserve_bad = [r for r in rows if r["reserved"] != r["placed_qty"]]
    total = len(rows)
    ok = total - len(ledger_bad)
    return {
        "reconciled": not ledger_bad and not reserve_bad,
        "pairs_checked": total,
        "ledger_mismatches": len(ledger_bad),
        "reservation_mismatches": len(reserve_bad),
        "reconciled_pct": round(100.0 * ok / total, 2) if total else 100.0,
        "mismatch_details": (ledger_bad + reserve_bad)[:20],
    }
