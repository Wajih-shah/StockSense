"""Deadlock-free inter-warehouse transfers using deterministic (sorted) lock ordering."""

from __future__ import annotations

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from app.errors import ConflictError, InsufficientStockError, NotFoundError
from app.schemas import TransferCreate
from app.services import alerts

TRANSFER_SELECT = """
SELECT t.id, t.product_id, p.sku, p.name AS product_name,
       t.from_warehouse_id, wf.code AS from_warehouse_code,
       t.to_warehouse_id,   wt.code AS to_warehouse_code,
       t.quantity, t.status, t.note, t.created_at
FROM transfers t
JOIN products p    ON p.id  = t.product_id
JOIN warehouses wf ON wf.id = t.from_warehouse_id
JOIN warehouses wt ON wt.id = t.to_warehouse_id
"""


async def _assert_refs(conn: AsyncConnection, data: TransferCreate) -> None:
    cur = await conn.execute(
        """
        SELECT (SELECT COUNT(*) FROM warehouses WHERE id = ANY(%s))::int AS wh_count,
               EXISTS (SELECT 1 FROM products WHERE id = %s) AS prod
        """,
        ([data.from_warehouse_id, data.to_warehouse_id], data.product_id),
    )
    row = await cur.fetchone()
    if row["wh_count"] != 2:
        raise NotFoundError("Source or destination warehouse not found")
    if not row["prod"]:
        raise NotFoundError(f"Product {data.product_id} not found")


async def create_transfer(pool: AsyncConnectionPool, data: TransferCreate) -> dict:
    src, dst, prod, qty = data.from_warehouse_id, data.to_warehouse_id, data.product_id, data.quantity

    async with pool.connection() as conn:
        await _assert_refs(conn, data)

        # Ensure the destination slot exists in its OWN tiny autocommit statement, so
        # the main transaction only ever locks pre-existing rows (no insert-lock races).
        await conn.execute(
            """
            INSERT INTO inventory (warehouse_id, product_id, on_hand, reserved)
            VALUES (%s, %s, 0, 0) ON CONFLICT (warehouse_id, product_id) DO NOTHING
            """,
            (dst, prod),
        )

        try:
            async with conn.transaction():
                # Lock BOTH rows in ascending warehouse_id order -> A->B and B->A
                # transfers always acquire locks in the same sequence: no cycles.
                cur = await conn.execute(
                    """
                    SELECT warehouse_id, on_hand, reserved
                    FROM inventory
                    WHERE product_id = %s AND warehouse_id = ANY(%s)
                    ORDER BY warehouse_id ASC
                    FOR UPDATE
                    """,
                    (prod, [src, dst]),
                )
                rows = {r["warehouse_id"]: r for r in await cur.fetchall()}
                source = rows.get(src)
                available = (source["on_hand"] - source["reserved"]) if source else 0
                if available < qty:
                    raise InsufficientStockError(
                        f"Insufficient stock at source: requested {qty}, available {available}",
                        requested=qty, available=available,
                    )

                await conn.execute(
                    "UPDATE inventory SET on_hand = on_hand - %s, updated_at = NOW() WHERE warehouse_id = %s AND product_id = %s",
                    (qty, src, prod),
                )
                await conn.execute(
                    "UPDATE inventory SET on_hand = on_hand + %s, updated_at = NOW() WHERE warehouse_id = %s AND product_id = %s",
                    (qty, dst, prod),
                )
                cur = await conn.execute(
                    """
                    INSERT INTO transfers (product_id, from_warehouse_id, to_warehouse_id, quantity, status, note)
                    VALUES (%s, %s, %s, %s, 'COMPLETED', %s) RETURNING id
                    """,
                    (prod, src, dst, qty, data.note),
                )
                transfer_id = (await cur.fetchone())["id"]
                await conn.execute(
                    """
                    INSERT INTO stock_movements (warehouse_id, product_id, movement_type, quantity_delta, reference_id, note)
                    VALUES (%s, %s, 'TRANSFER_OUT', %s, %s, %s),
                           (%s, %s, 'TRANSFER_IN',  %s, %s, %s)
                    """,
                    (
                        src, prod, -qty, transfer_id, f"Transfer #{transfer_id} to warehouse {dst}",
                        dst, prod, qty, transfer_id, f"Transfer #{transfer_id} from warehouse {src}",
                    ),
                )
                for wh in sorted((src, dst)):
                    await alerts.evaluate(conn, wh, prod)

                cur = await conn.execute(TRANSFER_SELECT + " WHERE t.id = %s", (transfer_id,))
                return await cur.fetchone()
        except ConflictError as exc:
            # Keep an audit trail of rejected transfers (no stock touched).
            await conn.execute(
                """
                INSERT INTO transfers (product_id, from_warehouse_id, to_warehouse_id, quantity, status, note)
                VALUES (%s, %s, %s, %s, 'FAILED', %s)
                """,
                (prod, src, dst, qty, f"Rejected: {exc.message}"),
            )
            raise


async def list_transfers(
    conn: AsyncConnection, warehouse_id: int | None = None, status: str | None = None, limit: int = 200
) -> list[dict]:
    cur = await conn.execute(
        TRANSFER_SELECT
        + """
        WHERE (%(wh)s::int IS NULL OR t.from_warehouse_id = %(wh)s::int OR t.to_warehouse_id = %(wh)s::int)
          AND (%(st)s::text IS NULL OR t.status = %(st)s::text)
        ORDER BY t.created_at DESC, t.id DESC
        LIMIT %(limit)s
        """,
        {"wh": warehouse_id, "st": status, "limit": limit},
    )
    return await cur.fetchall()
