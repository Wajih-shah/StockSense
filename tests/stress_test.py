"""Standalone high-concurrency & integrity verification suite for StockSense.

Executes all four verification checks against a live StockSense server:
  1. Scarce-stock burst: 60 simultaneous buyers vs 20 units at Multan Express (WH-MUX / SKU-LAP-01)
     + 100 simultaneous buyers vs 25 units on an isolated slot (0 oversold, 0 HTTP 500s).
  2. Idempotent retry safety: 10 simultaneous requests sharing one Idempotency-Key -> 1 order & -1 stock.
  3. Bidirectional transfer deadlock test: 25 WH-LHR -> WH-KHI + 25 WH-KHI -> WH-LHR simultaneously -> 0 deadlocks.
  4. Ledger reconciliation audit (/api/health): inventory.on_hand == SUM(stock_movements.quantity_delta).

Usage:
    python tests/stress_test.py
    API_URL=http://localhost:8000 python tests/stress_test.py
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
import uuid

import httpx

DEFAULT_API_URL = os.getenv("API_URL", "http://localhost:8000")


def _banner(title: str) -> None:
    print(f"\n{'=' * 74}\n  {title}\n{'=' * 74}")


async def _find_by_code(client: httpx.AsyncClient) -> tuple[dict[str, dict], dict[str, dict]]:
    whs = {w["code"]: w for w in (await client.get("/api/warehouses")).raise_for_status().json()}
    prods = {p["sku"]: p for p in (await client.get("/api/products")).raise_for_status().json()}
    return whs, prods


async def _slot(client: httpx.AsyncClient, wh_id: int, prod_id: int) -> dict:
    res = await client.get("/api/inventory", params={"warehouse_id": wh_id, "product_id": prod_id})
    res.raise_for_status()
    rows = res.json()
    assert len(rows) == 1, f"Expected inventory slot for wh={wh_id} prod={prod_id}, got {rows}"
    return rows[0]


async def _ensure_available(client: httpx.AsyncClient, wh_id: int, prod_id: int, target_available: int) -> dict:
    """Bring ``(wh_id, prod_id)`` to ``available == target_available`` via ledger-clean ADJUSTMENT."""
    slot = await _slot(client, wh_id, prod_id)
    delta = target_available - slot["available"]
    if delta != 0:
        res = await client.post(
            "/api/movements",
            json={
                "warehouse_id": wh_id,
                "product_id": prod_id,
                "movement_type": "ADJUSTMENT",
                "quantity": delta,
                "note": f"stress_test setup: set available={target_available}",
            },
        )
        res.raise_for_status()
    return await _slot(client, wh_id, prod_id)


# --------------------------------------------------------------------------- #
# 1. 60-user WH-MUX burst + 100-user burst on scarce stock
# --------------------------------------------------------------------------- #
async def check_concurrent_orders_scarce_stock(
    client: httpx.AsyncClient, whs: dict[str, dict], prods: dict[str, dict], keep_orders: bool = False
) -> None:
    _banner("TEST 1A · 60 Concurrent Buyers vs 20 Units (WH-MUX · SKU-LAP-01)")
    mux = whs["WH-MUX"]
    lap = prods["SKU-LAP-01"]

    before = await _ensure_available(client, mux["id"], lap["id"], 20)
    assert before["available"] == 20

    gate = asyncio.Event()

    async def place_one(i: int) -> httpx.Response:
        await gate.wait()
        return await client.post(
            "/api/orders",
            json={
                "customer_name": f"MUX-Burst-Buyer-{i:03d}",
                "warehouse_id": mux["id"],
                "product_id": lap["id"],
                "quantity": 1,
            },
        )

    tasks = [asyncio.create_task(place_one(i)) for i in range(60)]
    await asyncio.sleep(0.02)
    t0 = time.perf_counter()
    gate.set()
    responses = await asyncio.gather(*tasks)
    elapsed_ms = (time.perf_counter() - t0) * 1000

    succeeded = [r for r in responses if r.status_code == 201]
    rejected_409 = [r for r in responses if r.status_code == 409]
    http_500 = [r for r in responses if r.status_code >= 500]
    other = [r for r in responses if r.status_code not in (201, 409) and r.status_code < 500]

    after = await _slot(client, mux["id"], lap["id"])
    print(
        f"  Completed 60 concurrent HTTP orders in {elapsed_ms:.1f} ms\n"
        f"  -> 201 Placed: {len(succeeded)} | 409 Rejected: {len(rejected_409)} | "
        f"5xx Errors: {len(http_500)} | Other: {len(other)}\n"
        f"  -> Inventory after: on_hand={after['on_hand']}, reserved={after['reserved']}, available={after['available']}"
    )

    assert len(succeeded) == 20, f"Expected 20 succeeded, got {len(succeeded)}"
    assert len(rejected_409) == 40, f"Expected 40 HTTP 409 rejections, got {len(rejected_409)}"
    assert len(http_500) == 0, f"Expected 0 HTTP 5xx errors, got {len(http_500)}"
    assert len(other) == 0
    assert after["reserved"] == before["reserved"] + 20
    assert after["available"] == 0
    assert after["reserved"] <= after["on_hand"]

    if not keep_orders:
        # Release test reservations so WH-MUX returns to 20 available for live dashboard demos
        await asyncio.gather(
            *(client.post(f"/api/orders/{r.json()['id']}/cancel") for r in succeeded)
        )
        restored = await _slot(client, mux["id"], lap["id"])
        assert restored["available"] == 20
        print("  -> Released 20 test reservations (WH-MUX restored to 20 available for live demos).")

    # 1B: 100-user burst on an isolated warehouse/SKU (25 available)
    _banner("TEST 1B · 100 Concurrent Buyers vs 25 Units (Isolated High-Contention Slot)")
    tag = uuid.uuid4().hex[:6].upper()
    wh = (
        await client.post(
            "/api/warehouses",
            json={"code": f"WH-S{tag}", "name": f"Stress Depot {tag}", "city": "Multan", "capacity": 2000},
        )
    ).raise_for_status().json()
    prod = (
        await client.post(
            "/api/products",
            json={"sku": f"SKU-S{tag}", "name": f"Stress GPU {tag}", "category": "Electronics", "unit_price": 499},
        )
    ).raise_for_status().json()
    await client.post(
        "/api/movements",
        json={"warehouse_id": wh["id"], "product_id": prod["id"], "movement_type": "IN", "quantity": 25},
    )

    gate100 = asyncio.Event()

    async def place_100(i: int) -> httpx.Response:
        await gate100.wait()
        return await client.post(
            "/api/orders",
            json={
                "customer_name": f"Load100-Buyer-{i:03d}",
                "warehouse_id": wh["id"],
                "product_id": prod["id"],
                "quantity": 1,
            },
        )

    tasks100 = [asyncio.create_task(place_100(i)) for i in range(100)]
    await asyncio.sleep(0.02)
    t0 = time.perf_counter()
    gate100.set()
    res100 = await asyncio.gather(*tasks100)
    elapsed100 = (time.perf_counter() - t0) * 1000

    ok100 = [r for r in res100 if r.status_code == 201]
    rej100 = [r for r in res100 if r.status_code == 409]
    err100 = [r for r in res100 if r.status_code >= 500]
    slot100 = await _slot(client, wh["id"], prod["id"])

    print(
        f"  Completed 100 concurrent HTTP orders in {elapsed100:.1f} ms\n"
        f"  -> 201 Placed: {len(ok100)} | 409 Rejected: {len(rej100)} | 5xx Errors: {len(err100)}\n"
        f"  -> Inventory after: on_hand={slot100['on_hand']}, reserved={slot100['reserved']}, available={slot100['available']}"
    )
    assert len(ok100) == 25
    assert len(rej100) == 75
    assert len(err100) == 0
    assert (slot100["on_hand"], slot100["reserved"], slot100["available"]) == (25, 25, 0)


# --------------------------------------------------------------------------- #
# 2. Idempotent retry safety (10 simultaneous identical keys)
# --------------------------------------------------------------------------- #
async def check_idempotent_retry_burst(
    client: httpx.AsyncClient, whs: dict[str, dict], prods: dict[str, dict]
) -> None:
    _banner("TEST 2 · Idempotent Retry Safety (10 Simultaneous Identical Keys)")
    khi = whs["WH-KHI"]
    ssd = prods["SKU-SSD-04"]

    before = await _slot(client, khi["id"], ssd["id"])
    assert before["available"] >= 5, "Need at least 5 units in WH-KHI / SKU-SSD-04"

    shared_key = f"stress-idem-{uuid.uuid4().hex}"
    gate = asyncio.Event()

    async def retry_call() -> httpx.Response:
        await gate.wait()
        return await client.post(
            "/api/orders",
            headers={"Idempotency-Key": shared_key},
            json={
                "customer_name": "Idempotent Retry Client",
                "warehouse_id": khi["id"],
                "product_id": ssd["id"],
                "quantity": 1,
            },
        )

    tasks = [asyncio.create_task(retry_call()) for _ in range(10)]
    await asyncio.sleep(0.02)
    gate.set()
    responses = await asyncio.gather(*tasks)

    statuses = [r.status_code for r in responses]
    assert all(s in (200, 201) for s in statuses), f"Unexpected status codes: {statuses}"

    order_ids = {r.json()["id"] for r in responses}
    after = await _slot(client, khi["id"], ssd["id"])

    print(
        f"  Statuses across 10 racing retries: {statuses}\n"
        f"  -> Unique order_ids returned: {order_ids}\n"
        f"  -> Available delta: {after['available'] - before['available']} (reserved delta: +{after['reserved'] - before['reserved']})"
    )

    assert len(order_ids) == 1, f"Expected 1 unique order_id, got {order_ids}"
    assert after["reserved"] == before["reserved"] + 1
    assert after["available"] == before["available"] - 1

    # Cancel the single test order so WH-KHI stock stays clean
    only_id = next(iter(order_ids))
    (await client.post(f"/api/orders/{only_id}/cancel")).raise_for_status()


# --------------------------------------------------------------------------- #
# 3. Bidirectional transfer deadlock test (25 A->B + 25 B->A simultaneously)
# --------------------------------------------------------------------------- #
async def check_bidirectional_transfers(
    client: httpx.AsyncClient, whs: dict[str, dict], prods: dict[str, dict]
) -> None:
    _banner("TEST 3 · Bidirectional Transfer Deadlock Test (25 LHR->KHI + 25 KHI->LHR)")
    lhr = whs["WH-LHR"]
    khi = whs["WH-KHI"]
    key = prods["SKU-KEY-03"]

    lhr_before = await _slot(client, lhr["id"], key["id"])
    khi_before = await _slot(client, khi["id"], key["id"])
    combined_before = lhr_before["on_hand"] + khi_before["on_hand"]
    assert lhr_before["available"] >= 30 and khi_before["available"] >= 30

    gate = asyncio.Event()

    async def xfer(src_id: int, dst_id: int, idx: int) -> httpx.Response:
        await gate.wait()
        return await client.post(
            "/api/transfers",
            json={
                "product_id": key["id"],
                "from_warehouse_id": src_id,
                "to_warehouse_id": dst_id,
                "quantity": 1,
                "note": f"Bidirectional deadlock test #{idx}",
            },
        )

    tasks = []
    for i in range(25):
        tasks.append(asyncio.create_task(xfer(lhr["id"], khi["id"], i)))
        tasks.append(asyncio.create_task(xfer(khi["id"], lhr["id"], i)))

    await asyncio.sleep(0.02)
    t0 = time.perf_counter()
    gate.set()
    responses = await asyncio.gather(*tasks)
    elapsed_ms = (time.perf_counter() - t0) * 1000

    completed = [r for r in responses if r.status_code == 201]
    deadlocks_or_5xx = [r for r in responses if r.status_code >= 500]

    lhr_after = await _slot(client, lhr["id"], key["id"])
    khi_after = await _slot(client, khi["id"], key["id"])
    combined_after = lhr_after["on_hand"] + khi_after["on_hand"]

    print(
        f"  Completed 50 opposite-direction transfers in {elapsed_ms:.1f} ms\n"
        f"  -> 201 Completed: {len(completed)} | Deadlocks / 5xx: {len(deadlocks_or_5xx)}\n"
        f"  -> WH-LHR on_hand: {lhr_before['on_hand']} -> {lhr_after['on_hand']} | "
        f"WH-KHI on_hand: {khi_before['on_hand']} -> {khi_after['on_hand']}\n"
        f"  -> Combined stock: {combined_before} -> {combined_after}"
    )

    assert len(deadlocks_or_5xx) == 0, f"Deadlock/5xx detected: {[r.text for r in deadlocks_or_5xx]}"
    assert len(completed) == 50, f"Expected 50 completed transfers, got {len(completed)}"
    assert combined_after == combined_before, "Conservation of stock violated across warehouses!"
    assert lhr_after["on_hand"] == lhr_before["on_hand"]
    assert khi_after["on_hand"] == khi_before["on_hand"]


# --------------------------------------------------------------------------- #
# 4. Ledger reconciliation audit (/api/health)
# --------------------------------------------------------------------------- #
async def check_ledger_reconciliation(client: httpx.AsyncClient) -> None:
    _banner("TEST 4 · Global Ledger Reconciliation Audit (GET /api/health)")
    res = await client.get("/api/health")
    res.raise_for_status()
    body = res.json()
    ledger = body["ledger"]

    print(
        f"  Service status : {body['status']} ({body['db_version']})\n"
        f"  Pairs audited  : {ledger['pairs_checked']}\n"
        f"  Ledger match   : {ledger['reconciled_pct']}% "
        f"(ledger_mismatches={ledger['ledger_mismatches']}, "
        f"reservation_mismatches={ledger['reservation_mismatches']})"
    )

    assert body["status"] == "ok"
    assert ledger["reconciled"] is True, f"Ledger mismatch details: {ledger['mismatch_details']}"
    assert ledger["ledger_mismatches"] == 0
    assert ledger["reservation_mismatches"] == 0
    assert ledger["reconciled_pct"] == 100.0


async def main(api_url: str, keep_orders: bool) -> None:
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=api_url, timeout=60.0, limits=limits) as client:
        whs, prods = await _find_by_code(client)
        await check_concurrent_orders_scarce_stock(client, whs, prods, keep_orders=keep_orders)
        await check_idempotent_retry_burst(client, whs, prods)
        await check_bidirectional_transfers(client, whs, prods)
        await check_ledger_reconciliation(client)

    _banner("ALL 4 CONCURRENCY & INTEGRITY VERIFICATION CHECKS PASSED (100%)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="StockSense concurrency & deadlock stress test")
    parser.add_argument("--url", default=DEFAULT_API_URL, help="Base URL of StockSense API")
    parser.add_argument(
        "--keep-orders",
        action="store_true",
        help="Keep the 20 placed orders on WH-MUX instead of cancelling them after verification",
    )
    args = parser.parse_args()
    try:
        asyncio.run(main(args.url, args.keep_orders))
    except Exception as exc:
        print(f"\n[FAIL] {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(1)
