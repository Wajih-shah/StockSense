"""End-to-end pytest suite covering the StockSense inventory & order lifecycle.

Runs against a live StockSense server (default ``API_URL=http://localhost:8000``),
both inside Docker (``docker compose exec api pytest``) and from the host.
"""

from __future__ import annotations

import os
import uuid

import httpx
import pytest
import pytest_asyncio

API_URL = os.getenv("API_URL", "http://localhost:8000")


def _uid() -> str:
    return uuid.uuid4().hex[:8].upper()


@pytest_asyncio.fixture
async def client():
    async with httpx.AsyncClient(base_url=API_URL, timeout=30.0) as c:
        yield c


async def _create_test_pair(
    client: httpx.AsyncClient,
    *,
    initial_stock: int = 30,
    threshold: int = 10,
) -> tuple[dict, dict]:
    """Create an isolated warehouse + SKU and seed ``initial_stock`` via an IN movement."""
    tag = _uid()
    wh_res = await client.post(
        "/api/warehouses",
        json={
            "code": f"WH-T{tag}",
            "name": f"Test Hub {tag}",
            "city": "Lahore",
            "capacity": 5000,
        },
    )
    assert wh_res.status_code == 201, wh_res.text
    wh = wh_res.json()

    prod_res = await client.post(
        "/api/products",
        json={
            "sku": f"SKU-T{tag}",
            "name": f"Test Device {tag}",
            "category": "Testing",
            "unit_price": 199.50,
            "low_stock_threshold": threshold,
        },
    )
    assert prod_res.status_code == 201, prod_res.text
    prod = prod_res.json()

    if initial_stock > 0:
        mv_res = await client.post(
            "/api/movements",
            json={
                "warehouse_id": wh["id"],
                "product_id": prod["id"],
                "movement_type": "IN",
                "quantity": initial_stock,
                "note": "Initial test stock",
            },
        )
        assert mv_res.status_code == 201, mv_res.text

    return wh, prod


async def _get_slot(client: httpx.AsyncClient, warehouse_id: int, product_id: int) -> dict:
    res = await client.get(
        "/api/inventory", params={"warehouse_id": warehouse_id, "product_id": product_id}
    )
    assert res.status_code == 200
    items = res.json()
    assert len(items) == 1
    return items[0]


@pytest.mark.asyncio
async def test_health_dashboard_and_five_seeded_warehouses(client: httpx.AsyncClient):
    # Admin UI HTML
    ui = await client.get("/")
    assert ui.status_code == 200
    assert "StockSense" in ui.text

    # Health & ledger reconciliation
    health = await client.get("/api/health")
    assert health.status_code == 200
    body = health.json()
    assert body["status"] == "ok"
    assert body["database"] == "up"
    assert body["ledger"]["reconciled"] is True
    assert body["ledger"]["ledger_mismatches"] == 0
    assert body["ledger"]["reservation_mismatches"] == 0

    # 5 regional warehouses seeded
    warehouses = (await client.get("/api/warehouses")).json()
    codes = {w["code"] for w in warehouses}
    assert {"WH-LHR", "WH-KHI", "WH-ISB", "WH-FSD", "WH-MUX"}.issubset(codes)

    # 5 core SKUs seeded
    products = (await client.get("/api/products")).json()
    skus = {p["sku"] for p in products}
    assert {"SKU-LAP-01", "SKU-MON-02", "SKU-KEY-03", "SKU-SSD-04", "SKU-RTR-05"}.issubset(skus)

    # Dashboard summary
    summary = await client.get("/api/dashboard/summary")
    assert summary.status_code == 200
    assert summary.json()["totals"]["warehouses"] >= 5


@pytest.mark.asyncio
async def test_duplicate_warehouse_and_product_return_409(client: httpx.AsyncClient):
    wh, prod = await _create_test_pair(client, initial_stock=0)

    dup_wh = await client.post(
        "/api/warehouses",
        json={"code": wh["code"], "name": "Dup", "city": "Karachi", "capacity": 1000},
    )
    assert dup_wh.status_code == 409

    dup_prod = await client.post(
        "/api/products",
        json={"sku": prod["sku"], "name": "Dup", "category": "Dup", "unit_price": 10},
    )
    assert dup_prod.status_code == 409


@pytest.mark.asyncio
async def test_restock_adjustment_and_reserved_floor_guard(client: httpx.AsyncClient):
    wh, prod = await _create_test_pair(client, initial_stock=25, threshold=5)

    # Signed negative ADJUSTMENT (-5 -> 20 on_hand)
    adj = await client.post(
        "/api/movements",
        json={
            "warehouse_id": wh["id"],
            "product_id": prod["id"],
            "movement_type": "ADJUSTMENT",
            "quantity": -5,
            "note": "Cycle count correction",
        },
    )
    assert adj.status_code == 201
    assert adj.json()["quantity_delta"] == -5

    # Reserve 15 units via an order -> available = 5
    order = await client.post(
        "/api/orders",
        json={
            "customer_name": " Ayesha Khan ",
            "warehouse_id": wh["id"],
            "product_id": prod["id"],
            "quantity": 15,
        },
    )
    assert order.status_code == 201

    # Attempting to write off 10 units via OUT must fail (would drop on_hand=10 < reserved=15)
    bad_out = await client.post(
        "/api/movements",
        json={
            "warehouse_id": wh["id"],
            "product_id": prod["id"],
            "movement_type": "OUT",
            "quantity": 10,
            "note": "Damaged units",
        },
    )
    assert bad_out.status_code == 409

    slot = await _get_slot(client, wh["id"], prod["id"])
    assert (slot["on_hand"], slot["reserved"], slot["available"]) == (20, 15, 5)


@pytest.mark.asyncio
async def test_order_place_deliver_cancel_and_invalid_transitions(client: httpx.AsyncClient):
    wh, prod = await _create_test_pair(client, initial_stock=20, threshold=5)

    # 1. Place order A (8 units) -> on_hand=20, reserved=8, available=12
    res_a = await client.post(
        "/api/orders",
        json={
            "customer_name": "Bilal Ahmed",
            "warehouse_id": wh["id"],
            "product_id": prod["id"],
            "quantity": 8,
        },
    )
    assert res_a.status_code == 201
    order_a = res_a.json()
    assert order_a["status"] == "PLACED"

    slot = await _get_slot(client, wh["id"], prod["id"])
    assert (slot["on_hand"], slot["reserved"], slot["available"]) == (20, 8, 12)

    # 2. Deliver order A -> on_hand=12, reserved=0, available=12 + OUT ledger entry
    del_a = await client.post(f"/api/orders/{order_a['id']}/deliver")
    assert del_a.status_code == 200
    assert del_a.json()["status"] == "DELIVERED"

    slot = await _get_slot(client, wh["id"], prod["id"])
    assert (slot["on_hand"], slot["reserved"], slot["available"]) == (12, 0, 12)

    # Double delivery & cancel-after-delivery must return 409
    assert (await client.post(f"/api/orders/{order_a['id']}/deliver")).status_code == 409
    assert (await client.post(f"/api/orders/{order_a['id']}/cancel")).status_code == 409

    # Verify OUT ledger entry references order_a
    mvs = (
        await client.get(
            "/api/movements",
            params={"warehouse_id": wh["id"], "product_id": prod["id"], "movement_type": "OUT"},
        )
    ).json()
    assert any(m["reference_id"] == order_a["id"] and m["quantity_delta"] == -8 for m in mvs)

    # 3. Place order B (7 units) then cancel -> reserved returns to 0, available back to 12
    res_b = await client.post(
        "/api/orders",
        json={
            "customer_name": "Sara Malik",
            "warehouse_id": wh["id"],
            "product_id": prod["id"],
            "quantity": 7,
        },
    )
    assert res_b.status_code == 201
    order_b = res_b.json()

    can_b = await client.post(f"/api/orders/{order_b['id']}/cancel")
    assert can_b.status_code == 200
    assert can_b.json()["status"] == "CANCELLED"

    slot = await _get_slot(client, wh["id"], prod["id"])
    assert (slot["on_hand"], slot["reserved"], slot["available"]) == (12, 0, 12)

    # Double cancel & deliver-after-cancel must return 409
    assert (await client.post(f"/api/orders/{order_b['id']}/cancel")).status_code == 409
    assert (await client.post(f"/api/orders/{order_b['id']}/deliver")).status_code == 409

    # 4. Oversell attempt (13 > 12 available) must return 409
    over = await client.post(
        "/api/orders",
        json={
            "customer_name": "Oversell Buyer",
            "warehouse_id": wh["id"],
            "product_id": prod["id"],
            "quantity": 13,
        },
    )
    assert over.status_code == 409


@pytest.mark.asyncio
async def test_idempotency_key_and_auto_warehouse_routing(client: httpx.AsyncClient):
    wh_low, prod = await _create_test_pair(client, initial_stock=10, threshold=5)

    # Second warehouse with much higher stock for the same product
    tag = _uid()
    wh_high = (
        await client.post(
            "/api/warehouses",
            json={"code": f"WH-H{tag}", "name": f"High Hub {tag}", "city": "Karachi", "capacity": 9000},
        )
    ).json()
    await client.post(
        "/api/movements",
        json={
            "warehouse_id": wh_high["id"],
            "product_id": prod["id"],
            "movement_type": "IN",
            "quantity": 90,
            "note": "Bulk stock",
        },
    )

    idem_key = f"idem-{uuid.uuid4().hex}"
    payload = {"customer_name": "Auto Route Buyer", "product_id": prod["id"], "quantity": 6}

    # First request -> 201 Created, auto-routed to wh_high
    first = await client.post("/api/orders", json=payload, headers={"Idempotency-Key": idem_key})
    assert first.status_code == 201
    o1 = first.json()
    assert o1["warehouse_id"] == wh_high["id"]
    assert o1["idempotent_replay"] is False

    # Second request with identical Idempotency-Key -> 200 OK replay, stock untouched
    second = await client.post("/api/orders", json=payload, headers={"Idempotency-Key": idem_key})
    assert second.status_code == 200
    o2 = second.json()
    assert o2["id"] == o1["id"]
    assert o2["idempotent_replay"] is True

    slot = await _get_slot(client, wh_high["id"], prod["id"])
    assert (slot["on_hand"], slot["reserved"], slot["available"]) == (90, 6, 84)


@pytest.mark.asyncio
async def test_transfer_and_low_stock_alert_auto_resolution(client: httpx.AsyncClient):
    wh_src, prod = await _create_test_pair(client, initial_stock=60, threshold=15)
    tag = _uid()
    wh_dst = (
        await client.post(
            "/api/warehouses",
            json={"code": f"WH-D{tag}", "name": f"Dest Hub {tag}", "city": "Multan", "capacity": 2000},
        )
    ).json()
    # Seed destination with 20 units (above threshold 15 -> no alert yet)
    await client.post(
        "/api/movements",
        json={"warehouse_id": wh_dst["id"], "product_id": prod["id"], "movement_type": "IN", "quantity": 20},
    )

    # Order 10 units at destination -> available drops to 10 (<= 15) -> active alert created
    order = (
        await client.post(
            "/api/orders",
            json={
                "customer_name": "Alert Trigger",
                "warehouse_id": wh_dst["id"],
                "product_id": prod["id"],
                "quantity": 10,
            },
        )
    ).json()

    active_alerts = (
        await client.get("/api/alerts", params={"status": "active", "warehouse_id": wh_dst["id"]})
    ).json()
    assert any(a["product_id"] == prod["id"] and not a["is_resolved"] for a in active_alerts)

    # Same-warehouse transfer must fail validation with 422
    same = await client.post(
        "/api/transfers",
        json={
            "product_id": prod["id"],
            "from_warehouse_id": wh_src["id"],
            "to_warehouse_id": wh_src["id"],
            "quantity": 5,
        },
    )
    assert same.status_code == 422

    # Transfer exceeding source stock must return 409 without mutating stock
    too_big = await client.post(
        "/api/transfers",
        json={
            "product_id": prod["id"],
            "from_warehouse_id": wh_src["id"],
            "to_warehouse_id": wh_dst["id"],
            "quantity": 999,
        },
    )
    assert too_big.status_code == 409

    # Valid transfer of 15 units from wh_src -> wh_dst lifts available to 25 (> 15) and resolves alert
    xfer = await client.post(
        "/api/transfers",
        json={
            "product_id": prod["id"],
            "from_warehouse_id": wh_src["id"],
            "to_warehouse_id": wh_dst["id"],
            "quantity": 15,
            "note": "Rebalance low-stock depot",
        },
    )
    assert xfer.status_code == 201
    assert xfer.json()["status"] == "COMPLETED"

    src_slot = await _get_slot(client, wh_src["id"], prod["id"])
    dst_slot = await _get_slot(client, wh_dst["id"], prod["id"])
    assert (src_slot["on_hand"], src_slot["available"]) == (45, 45)
    assert (dst_slot["on_hand"], dst_slot["reserved"], dst_slot["available"]) == (35, 10, 25)

    active_after = (
        await client.get("/api/alerts", params={"status": "active", "warehouse_id": wh_dst["id"]})
    ).json()
    assert not any(a["product_id"] == prod["id"] for a in active_after)

    resolved_after = (
        await client.get("/api/alerts", params={"status": "resolved", "warehouse_id": wh_dst["id"]})
    ).json()
    assert any(a["product_id"] == prod["id"] and a["is_resolved"] for a in resolved_after)

    # Clean up open order and assert 100% global ledger reconciliation
    await client.post(f"/api/orders/{order['id']}/cancel")
    health = (await client.get("/api/health")).json()
    assert health["ledger"]["reconciled"] is True
    assert health["ledger"]["reconciled_pct"] == 100.0
