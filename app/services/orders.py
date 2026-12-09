"""Order engine: place (row lock + idempotency), deliver, cancel, concurrency simulator.

Golden rule: stock is never checked in Python before the inventory row is locked
with ``SELECT ... FOR UPDATE`` inside the same transaction that mutates it.
"""

from __future__ import annotations

import asyncio
import statistics
import time

from psycopg import AsyncConnection, errors as pg_errors
from psycopg_pool import AsyncConnectionPool

from app.errors import ConflictError, InsufficientStockError, InvalidStateError, NotFoundError
from app.schemas import OrderCreate, SimulationRequest
from app.services import alerts

ORDER_SELECT = """
SELECT o.id, o.customer_name, o.warehouse_id, w.code AS warehouse_code, w.name AS warehouse_name,
       o.product_id, p.sku, p.name AS product_name, o.quantity, o.status, o.idempotency_key,
       (o.quantity * p.unit_price)::float8 AS order_value, o.created_at, o.updated_at
FROM orders o
JOIN warehouses w ON w.id = o.warehouse_id
JOIN products p   ON p.id = o.product_id
"""


async def _fetch_order(conn: AsyncConnection, order_id: int) -> dict | None:
    cur = await conn.execute(ORDER_SELECT + " WHERE o.id = %s", (order_id,))
    return await cur.fetchone()


async def _fetch_by_key(conn: AsyncConnection, key: str) -> dict | None:
    cur = await conn.execute(ORDER_SELECT + " WHERE o.idempotency_key = %s", (key,))
    return await cur.fetchone()


async def _auto_route(conn: AsyncConnection, product_id: int, quantity: int) -> int:
    """Pick the warehouse with the highest available stock that can fill the order.

    First pass uses SKIP LOCKED so concurrent buyers spread across warehouses instead
    of queueing on one row; if every candidate is busy we fall back to waiting.
    """
    sql = """
        SELECT warehouse_id FROM inventory
        WHERE product_id = %s AND (on_hand - reserved) >= %s
        ORDER BY (on_hand - reserved) DESC, warehouse_id ASC
        LIMIT 1
        FOR UPDATE {mode}
    """
    for mode in ("SKIP LOCKED", ""):
        cur = await conn.execute(sql.format(mode=mode), (product_id, quantity))
        row = await cur.fetchone()
        if row:
            return row["warehouse_id"]
    raise InsufficientStockError(
        f"No warehouse has {quantity} available unit(s) of product {product_id}",
        product_id=product_id,
    )


async def place_order(
    pool: AsyncConnectionPool, data: OrderCreate, idempotency_key: str | None = None
) -> tuple[dict, bool]:
    """Returns (order, replayed). ``replayed`` is True for idempotent replays."""
    async with pool.connection() as conn:
        # 1. Idempotency short-circuit (no inventory touched).
        if idempotency_key:
            existing = await _fetch_by_key(conn, idempotency_key)
            if existing:
                return existing, True

        cur = await conn.execute("SELECT 1 FROM products WHERE id = %s", (data.product_id,))
        if await cur.fetchone() is None:
            raise NotFoundError(f"Product {data.product_id} not found")
        if data.warehouse_id is not None:
            cur = await conn.execute("SELECT 1 FROM warehouses WHERE id = %s", (data.warehouse_id,))
            if await cur.fetchone() is None:
                raise NotFoundError(f"Warehouse {data.warehouse_id} not found")

        try:
            async with conn.transaction():
                # 2. Warehouse resolution (auto-routing locks the chosen row).
                warehouse_id = data.warehouse_id or await _auto_route(conn, data.product_id, data.quantity)

                # 3. Pessimistic row lock - competing buyers queue here.
                cur = await conn.execute(
                    """
                    SELECT i.on_hand, i.reserved, p.low_stock_threshold
                    FROM inventory i JOIN products p ON p.id = i.product_id
                    WHERE i.warehouse_id = %s AND i.product_id = %s
                    FOR UPDATE OF i
                    """,
                    (warehouse_id, data.product_id),
                )
                inv = await cur.fetchone()
                if inv is None:
                    raise InsufficientStockError(
                        f"Product {data.product_id} is not stocked in warehouse {warehouse_id}"
                    )

                # Same key may have committed while we waited on the lock.
                if idempotency_key:
                    existing = await _fetch_by_key(conn, idempotency_key)
                    if existing:
                        return existing, True

                # 4. Verify & reserve.
                available = inv["on_hand"] - inv["reserved"]
                if available < data.quantity:
                    raise InsufficientStockError(
                        f"Insufficient stock: requested {data.quantity}, available {available}",
                        requested=data.quantity, available=available, warehouse_id=warehouse_id,
                    )

                await conn.execute(
                    """
                    UPDATE inventory SET reserved = reserved + %s, updated_at = NOW()
                    WHERE warehouse_id = %s AND product_id = %s
                    """,
                    (data.quantity, warehouse_id, data.product_id),
                )
                cur = await conn.execute(
                    """
                    INSERT INTO orders (customer_name, warehouse_id, product_id, quantity, status, idempotency_key)
                    VALUES (%s, %s, %s, %s, 'PLACED', %s) RETURNING id
                    """,
                    (data.customer_name, warehouse_id, data.product_id, data.quantity, idempotency_key),
                )
                order_id = (await cur.fetchone())["id"]

                # 5. Alert check.
                await alerts.evaluate(conn, warehouse_id, data.product_id)
                order = await _fetch_order(conn, order_id)
            return order, False
        except pg_errors.UniqueViolation:
            # Race-safe idempotency backup: the winning request already committed.
            if idempotency_key:
                existing = await _fetch_by_key(conn, idempotency_key)
                if existing:
                    return existing, True
            raise


async def _transition(pool: AsyncConnectionPool, order_id: int, target: str) -> dict:
    async with pool.connection() as conn:
        async with conn.transaction():
            cur = await conn.execute("SELECT * FROM orders WHERE id = %s FOR UPDATE", (order_id,))
            order = await cur.fetchone()
            if order is None:
                raise NotFoundError(f"Order {order_id} not found")
            if order["status"] != "PLACED":
                raise InvalidStateError(
                    f"Order {order_id} is {order['status']}; only PLACED orders can be "
                    f"{'delivered' if target == 'DELIVERED' else 'cancelled'}",
                    current_status=order["status"],
                )

            wh, prod, qty = order["warehouse_id"], order["product_id"], order["quantity"]
            await conn.execute(
                "SELECT 1 FROM inventory WHERE warehouse_id = %s AND product_id = %s FOR UPDATE",
                (wh, prod),
            )

            if target == "DELIVERED":
                await conn.execute(
                    """
                    UPDATE inventory
                    SET on_hand = on_hand - %s, reserved = reserved - %s, updated_at = NOW()
                    WHERE warehouse_id = %s AND product_id = %s
                    """,
                    (qty, qty, wh, prod),
                )
                await conn.execute(
                    """
                    INSERT INTO stock_movements (warehouse_id, product_id, movement_type, quantity_delta, reference_id, note)
                    VALUES (%s, %s, 'OUT', %s, %s, %s)
                    """,
                    (wh, prod, -qty, order_id, f"Order #{order_id} delivered to {order['customer_name']}"),
                )
            else:
                await conn.execute(
                    """
                    UPDATE inventory SET reserved = reserved - %s, updated_at = NOW()
                    WHERE warehouse_id = %s AND product_id = %s
                    """,
                    (qty, wh, prod),
                )

            await conn.execute(
                "UPDATE orders SET status = %s, updated_at = NOW() WHERE id = %s", (target, order_id)
            )
            await alerts.evaluate(conn, wh, prod)
            return await _fetch_order(conn, order_id)


async def deliver_order(pool: AsyncConnectionPool, order_id: int) -> dict:
    return await _transition(pool, order_id, "DELIVERED")


async def cancel_order(pool: AsyncConnectionPool, order_id: int) -> dict:
    return await _transition(pool, order_id, "CANCELLED")


async def list_orders(
    conn: AsyncConnection,
    status: str | None = None,
    warehouse_id: int | None = None,
    limit: int = 200,
) -> list[dict]:
    cur = await conn.execute(
        ORDER_SELECT
        + """
        WHERE (%(st)s::text IS NULL OR o.status = %(st)s::text)
          AND (%(wh)s::int IS NULL OR o.warehouse_id = %(wh)s::int)
        ORDER BY o.created_at DESC, o.id DESC
        LIMIT %(limit)s
        """,
        {"st": status, "wh": warehouse_id, "limit": limit},
    )
    return await cur.fetchall()


async def get_order(conn: AsyncConnection, order_id: int) -> dict:
    order = await _fetch_order(conn, order_id)
    if order is None:
        raise NotFoundError(f"Order {order_id} not found")
    return order


# --------------------------------------------------------------------------- #
# Concurrency simulator
# --------------------------------------------------------------------------- #
async def _snapshot(conn: AsyncConnection, warehouse_id: int, product_id: int) -> dict | None:
    cur = await conn.execute(
        """
        SELECT on_hand, reserved, (on_hand - reserved) AS available
        FROM inventory WHERE warehouse_id = %s AND product_id = %s
        """,
        (warehouse_id, product_id),
    )
    return await cur.fetchone()


async def _resolve_target(conn: AsyncConnection, req: SimulationRequest) -> dict:
    cur = await conn.execute(
        """
        SELECT w.id AS warehouse_id, w.code AS warehouse_code, w.name AS warehouse_name,
               p.id AS product_id, p.sku, p.name AS product_name
        FROM warehouses w CROSS JOIN products p
        WHERE w.id = COALESCE(%s::int, (SELECT id FROM warehouses WHERE code = 'WH-MUX'))
          AND p.id = COALESCE(%s::int, (SELECT id FROM products WHERE sku = 'SKU-LAP-01'))
        """,
        (req.warehouse_id, req.product_id),
    )
    target = await cur.fetchone()
    if target is None:
        raise NotFoundError("Simulation target warehouse/product not found")
    return target


async def _reset_available(conn: AsyncConnection, wh: int, prod: int, target_available: int) -> None:
    async with conn.transaction():
        await conn.execute(
            "INSERT INTO inventory (warehouse_id, product_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
            (wh, prod),
        )
        cur = await conn.execute(
            "SELECT on_hand, reserved FROM inventory WHERE warehouse_id = %s AND product_id = %s FOR UPDATE",
            (wh, prod),
        )
        inv = await cur.fetchone()
        delta = target_available - (inv["on_hand"] - inv["reserved"])
        if delta == 0:
            return
        await conn.execute(
            "UPDATE inventory SET on_hand = on_hand + %s, updated_at = NOW() WHERE warehouse_id = %s AND product_id = %s",
            (delta, wh, prod),
        )
        await conn.execute(
            """
            INSERT INTO stock_movements (warehouse_id, product_id, movement_type, quantity_delta, note)
            VALUES (%s, %s, 'ADJUSTMENT', %s, %s)
            """,
            (wh, prod, delta, f"Concurrency simulator: reset available to {target_available}"),
        )
        await alerts.evaluate(conn, wh, prod)


def _pct(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, round(pct / 100 * len(ordered)) - 1))
    return round(ordered[idx], 1)


async def simulate_concurrency(pool: AsyncConnectionPool, req: SimulationRequest) -> dict:
    async with pool.connection() as conn:
        target = await _resolve_target(conn, req)
        wh, prod = target["warehouse_id"], target["product_id"]
        if req.reset_available_to is not None:
            await _reset_available(conn, wh, prod, req.reset_available_to)
        before = await _snapshot(conn, wh, prod)
    if before is None:
        raise NotFoundError(f"{target['sku']} is not stocked in {target['warehouse_code']}")

    gate = asyncio.Event()

    async def buyer(i: int):
        await gate.wait()  # release every buyer at the same instant
        t0 = time.perf_counter()
        try:
            order, _ = await place_order(
                pool,
                OrderCreate(
                    customer_name=f"Sim-Buyer-{i + 1:03d}",
                    product_id=prod,
                    warehouse_id=wh,
                    quantity=req.quantity,
                ),
            )
            return "placed", order["id"], (time.perf_counter() - t0) * 1000
        except ConflictError:
            return "rejected", None, (time.perf_counter() - t0) * 1000
        except Exception as exc:  # noqa: BLE001 - surfaced in report
            return "error", f"{type(exc).__name__}: {exc}", (time.perf_counter() - t0) * 1000

    tasks = [asyncio.create_task(buyer(i)) for i in range(req.concurrent_requests)]
    await asyncio.sleep(0)
    started = time.perf_counter()
    gate.set()
    results = await asyncio.gather(*tasks)
    duration_ms = (time.perf_counter() - started) * 1000

    placed_ids = [r[1] for r in results if r[0] == "placed"]
    rejected = sum(1 for r in results if r[0] == "rejected")
    errors = [r[1] for r in results if r[0] == "error"]
    latencies = [r[2] for r in results]

    async with pool.connection() as conn:
        after = await _snapshot(conn, wh, prod)

    expected_placed = min(req.concurrent_requests, max(0, before["available"]) // req.quantity)
    oversold = max(0, len(placed_ids) * req.quantity - before["available"])
    invariant_ok = after["reserved"] <= after["on_hand"] and after["available"] >= 0

    final = None
    if req.release_after and placed_ids:
        await asyncio.gather(*(cancel_order(pool, oid) for oid in placed_ids), return_exceptions=True)
        async with pool.connection() as conn:
            final = await _snapshot(conn, wh, prod)

    passed = (
        len(placed_ids) == expected_placed and not errors and oversold == 0 and invariant_ok
    )
    return {
        "verdict": "PASS" if passed else "FAIL",
        "target": target,
        "concurrent_requests": req.concurrent_requests,
        "quantity_per_order": req.quantity,
        "before": before,
        "after": after,
        "placed": len(placed_ids),
        "expected_placed": expected_placed,
        "rejected_409": rejected,
        "errors": len(errors),
        "error_samples": errors[:5],
        "oversold_units": oversold,
        "invariant_reserved_le_on_hand": invariant_ok,
        "duration_ms": round(duration_ms, 1),
        "latency_ms": {
            "p50": _pct(latencies, 50),
            "p95": _pct(latencies, 95),
            "max": round(max(latencies), 1) if latencies else 0.0,
            "mean": round(statistics.fmean(latencies), 1) if latencies else 0.0,
        },
        "placed_order_ids": placed_ids,
        "released": bool(req.release_after and placed_ids),
        "final": final,
    }
