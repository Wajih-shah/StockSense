"""Faker-powered synthetic data generator for StockSense.

Populates realistic warehouses, SKUs, restocks (IN), cycle-count adjustments,
inter-warehouse transfers, and customer orders across the full lifecycle
(PLACED / DELIVERED / CANCELLED) via the StockSense REST API so every stock
invariant, alert, and ledger reconciliation rule stays at 100%.

Usage:
    # Seed against running Docker / local server (http://localhost:8000)
    python scripts/seed_faker.py

    # Custom volume & reproducible seed
    python scripts/seed_faker.py --warehouses 3 --products 20 --orders 80 --transfers 20 --seed 42

    # Inside Docker container
    docker compose exec api python scripts/seed_faker.py

    # Preview generated Faker dataset offline without a running server
    python scripts/seed_faker.py --dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import sys
import uuid
from decimal import Decimal

import httpx
from faker import Faker

DEFAULT_API_URL = os.getenv("API_URL", "http://localhost:8000")

REGIONAL_HUBS = [
    ("WH-PEW", "Peshawar Frontier Hub", "Peshawar", 4500),
    ("WH-QTA", "Quetta Western Depot", "Quetta", 3500),
    ("WH-SKT", "Sialkot Export Center", "Sialkot", 5500),
    ("WH-GRW", "Gujranwala Industrial Store", "Gujranwala", 5000),
    ("WH-RWP", "Rawalpindi Metro Warehouse", "Rawalpindi", 6500),
    ("WH-HYD", "Hyderabad South Hub", "Hyderabad", 4000),
]

CATALOG_TEMPLATES: dict[str, list[tuple[str, str, tuple[int, int]]]] = {
    "Electronics": [
        ("LAP", "Business Ultrabook", (650, 1650)),
        ("MON", "IPS QHD Display", (210, 620)),
        ("TAB", "Industrial Scanner Tablet", (320, 780)),
        ("PRJ", "Laser Conference Projector", (480, 1100)),
    ],
    "Storage": [
        ("SSD", "NVMe Gen4 SSD", (75, 340)),
        ("HDD", "Enterprise NAS Drive", (120, 420)),
        ("SAN", "Portable RAID Enclosure", (190, 540)),
    ],
    "Networking": [
        ("RTR", "Dual-WAN Mesh Router", (110, 390)),
        ("SWT", "24-Port PoE+ Managed Switch", (240, 790)),
        ("WAP", "Ceiling Wi-Fi 7 Access Point", (140, 360)),
    ],
    "Accessories": [
        ("KEY", "Hot-Swap Mechanical Keyboard", (55, 175)),
        ("MSE", "Ergonomic Wireless Mouse", (28, 110)),
        ("DOC", "Thunderbolt 4 Docking Station", (145, 310)),
        ("HDS", "ANC VoIP Headset", (65, 220)),
    ],
    "Power & UPS": [
        ("UPS", "Line-Interactive Sinewave UPS", (180, 680)),
        ("PDU", "Rackmount Metered PDU", (130, 350)),
    ],
}


def build_fake_warehouses(fake: Faker, rng: random.Random, count: int) -> list[dict]:
    hubs = REGIONAL_HUBS[:]
    rng.shuffle(hubs)
    warehouses: list[dict] = []
    for i in range(count):
        if i < len(hubs):
            code, name, city, cap = hubs[i]
        else:
            city = fake.city()
            prefix = "".join(ch for ch in city.upper() if ch.isalpha())[:3].ljust(3, "X")
            code = f"WH-{prefix}{rng.randint(10, 99)}"
            name = f"{city} {rng.choice(['Distribution Hub', 'Logistics Depot', 'Fulfillment Center'])}"
            cap = rng.choice([3000, 4500, 6000, 8000])
        warehouses.append({"code": code, "name": name, "city": city, "capacity": cap})
    return warehouses


def build_fake_products(fake: Faker, rng: random.Random, count: int) -> list[dict]:
    categories = list(CATALOG_TEMPLATES.keys())
    products: list[dict] = []
    used_skus: set[str] = set()

    for _ in range(count):
        category = rng.choice(categories)
        tag, base_name, (low_p, high_p) = rng.choice(CATALOG_TEMPLATES[category])
        brand = fake.company().split()[0].strip(",.-").title()
        series = f"{rng.choice(['Pro', 'Max', 'Core', 'Edge', 'Prime'])}-{rng.randint(100, 999)}"

        sku = f"SKU-{tag}-{rng.randint(100, 9999)}"
        while sku in used_skus:
            sku = f"SKU-{tag}-{rng.randint(100, 9999)}"
        used_skus.add(sku)

        price = float(Decimal(rng.uniform(low_p, high_p)).quantize(Decimal("0.01")))
        threshold = rng.choice([10, 12, 15, 20, 25, 30])
        products.append(
            {
                "sku": sku,
                "name": f"{brand} {base_name} {series}",
                "category": category,
                "unit_price": price,
                "low_stock_threshold": threshold,
            }
        )
    return products


def build_customer_name(fake: Faker, rng: random.Random) -> str:
    if rng.random() < 0.45:
        return f"{fake.name()} ({fake.company()})"
    return fake.name()


async def seed_live(args: argparse.Namespace, fake: Faker, rng: random.Random) -> None:
    stats = {
        "warehouses_created": 0,
        "products_created": 0,
        "restocks_in": 0,
        "adjustments": 0,
        "transfers": 0,
        "orders_placed": 0,
        "orders_delivered": 0,
        "orders_cancelled": 0,
        "orders_rejected_409": 0,
    }

    async with httpx.AsyncClient(base_url=args.url, timeout=30.0) as client:
        # 0. Verify API reachability
        health = await client.get("/api/health")
        health.raise_for_status()

        # 1. Create additional Faker warehouses
        existing_whs = {w["code"]: w for w in (await client.get("/api/warehouses")).raise_for_status().json()}
        for payload in build_fake_warehouses(fake, rng, args.warehouses):
            if payload["code"] in existing_whs:
                continue
            res = await client.post("/api/warehouses", json=payload)
            if res.status_code == 201:
                wh = res.json()
                existing_whs[wh["code"]] = wh
                stats["warehouses_created"] += 1

        warehouses = list(existing_whs.values())

        # 2. Create Faker products (SKUs)
        existing_prods = {p["sku"]: p for p in (await client.get("/api/products")).raise_for_status().json()}
        new_products: list[dict] = []
        for payload in build_fake_products(fake, rng, args.products):
            res = await client.post("/api/products", json=payload)
            if res.status_code == 201:
                prod = res.json()
                existing_prods[prod["sku"]] = prod
                new_products.append(prod)
                stats["products_created"] += 1

        products = list(existing_prods.values())
        seed_targets = new_products or products

        # 3. Seed varied initial stock (IN movements) across warehouses
        for prod in seed_targets:
            # Stock each new product in 3..all warehouses with high/medium/low profiles
            chosen_whs = rng.sample(warehouses, k=min(len(warehouses), rng.randint(3, len(warehouses))))
            for wh in chosen_whs:
                profile = rng.choices(["high", "medium", "low"], weights=[0.35, 0.40, 0.25])[0]
                if profile == "high":
                    qty = rng.randint(90, 240)
                elif profile == "medium":
                    qty = rng.randint(30, 85)
                else:
                    # Deliberately near/below threshold to exercise low-stock alerts
                    qty = rng.randint(4, max(6, prod["low_stock_threshold"]))

                po_ref = f"PO-{fake.bothify(text='####-??').upper()}"
                res = await client.post(
                    "/api/movements",
                    json={
                        "warehouse_id": wh["id"],
                        "product_id": prod["id"],
                        "movement_type": "IN",
                        "quantity": qty,
                        "note": f"{po_ref} · {fake.company()} shipment",
                    },
                )
                if res.status_code == 201:
                    stats["restocks_in"] += 1

        # 4. Inter-warehouse transfers
        inv_rows = (await client.get("/api/inventory")).raise_for_status().json()
        rich_slots = [r for r in inv_rows if r["available"] >= 20]
        for _ in range(args.transfers):
            if not rich_slots or len(warehouses) < 2:
                break
            src_slot = rng.choice(rich_slots)
            candidates = [w for w in warehouses if w["id"] != src_slot["warehouse_id"]]
            dst_wh = rng.choice(candidates)
            qty = rng.randint(3, min(18, max(3, src_slot["available"] // 3)))

            res = await client.post(
                "/api/transfers",
                json={
                    "product_id": src_slot["product_id"],
                    "from_warehouse_id": src_slot["warehouse_id"],
                    "to_warehouse_id": dst_wh["id"],
                    "quantity": qty,
                    "note": f"Faker rebalance: {fake.bs()}",
                },
            )
            if res.status_code == 201:
                stats["transfers"] += 1
                src_slot["available"] -= qty

        # 5. Cycle-count adjustments (positive & small negative)
        inv_rows = (await client.get("/api/inventory")).raise_for_status().json()
        for _ in range(args.adjustments):
            if not inv_rows:
                break
            slot = rng.choice(inv_rows)
            delta = rng.choice([-3, -2, -1, 2, 4, 6, 10])
            if delta < 0 and slot["available"] + delta < 0:
                delta = rng.randint(1, 8)

            res = await client.post(
                "/api/movements",
                json={
                    "warehouse_id": slot["warehouse_id"],
                    "product_id": slot["product_id"],
                    "movement_type": "ADJUSTMENT",
                    "quantity": delta,
                    "note": f"Cycle count by {fake.name()}",
                },
            )
            if res.status_code == 201:
                stats["adjustments"] += 1
                slot["available"] += delta

        # 6. Customer orders + lifecycle transitions (PLACED / DELIVERED / CANCELLED)
        for _ in range(args.orders):
            prod = rng.choice(products)
            auto_route = rng.random() < 0.35
            order_payload: dict = {
                "customer_name": build_customer_name(fake, rng),
                "product_id": prod["id"],
                "quantity": rng.randint(1, 8),
            }
            if not auto_route:
                order_payload["warehouse_id"] = rng.choice(warehouses)["id"]

            idem_key = f"faker-{uuid.uuid4().hex}"
            res = await client.post(
                "/api/orders",
                json=order_payload,
                headers={"Idempotency-Key": idem_key},
            )
            if res.status_code == 409:
                stats["orders_rejected_409"] += 1
                continue
            if res.status_code not in (200, 201):
                continue

            order = res.json()
            outcome = rng.choices(["DELIVERED", "PLACED", "CANCELLED"], weights=[0.55, 0.25, 0.20])[0]
            if outcome == "DELIVERED":
                d_res = await client.post(f"/api/orders/{order['id']}/deliver")
                if d_res.status_code == 200:
                    stats["orders_delivered"] += 1
                else:
                    stats["orders_placed"] += 1
            elif outcome == "CANCELLED":
                c_res = await client.post(f"/api/orders/{order['id']}/cancel")
                if c_res.status_code == 200:
                    stats["orders_cancelled"] += 1
                else:
                    stats["orders_placed"] += 1
            else:
                stats["orders_placed"] += 1

        # 7. Final audit check
        final_health = (await client.get("/api/health")).raise_for_status().json()
        summary = (await client.get("/api/dashboard/summary")).raise_for_status().json()

    ledger = final_health["ledger"]
    totals = summary["totals"]
    print("\n" + "=" * 68)
    print("  StockSense · Faker Data Seeding Summary")
    print("=" * 68)
    for k, v in stats.items():
        print(f"  {k:<24}: {v}")
    print("-" * 68)
    print(
        f"  Network totals          : {totals['warehouses']} warehouses | "
        f"{totals['products']} SKUs | on_hand={totals['on_hand']} | "
        f"reserved={totals['reserved']} | available={totals['available']}"
    )
    print(
        f"  Open low-stock alerts   : {totals['open_alerts']} | "
        f"Ledger integrity: {ledger['reconciled_pct']}% (reconciled={ledger['reconciled']})"
    )
    print("=" * 68)

    if not ledger["reconciled"]:
        raise RuntimeError(f"Ledger reconciliation mismatch detected: {ledger}")


def run_dry_run(args: argparse.Namespace, fake: Faker, rng: random.Random) -> None:
    sample = {
        "warehouses": build_fake_warehouses(fake, rng, args.warehouses),
        "products": build_fake_products(fake, rng, min(args.products, 5)),
        "sample_customers": [build_customer_name(fake, rng) for _ in range(5)],
    }
    print(json.dumps(sample, indent=2))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Populate StockSense with realistic Faker data")
    parser.add_argument("--url", default=DEFAULT_API_URL, help="StockSense API base URL")
    parser.add_argument("--warehouses", type=int, default=2, help="Extra regional warehouses to add")
    parser.add_argument("--products", type=int, default=12, help="New SKUs to create and stock")
    parser.add_argument("--transfers", type=int, default=15, help="Inter-warehouse transfers to execute")
    parser.add_argument("--adjustments", type=int, default=10, help="Cycle-count adjustments to post")
    parser.add_argument("--orders", type=int, default=60, help="Customer orders to simulate")
    parser.add_argument("--seed", type=int, default=None, help="Optional RNG seed for reproducible data")
    parser.add_argument("--dry-run", action="store_true", help="Print sample Faker payloads without calling the API")
    return parser.parse_args()


if __name__ == "__main__":
    cli_args = parse_args()
    faker = Faker()
    if cli_args.seed is not None:
        Faker.seed(cli_args.seed)
    random_gen = random.Random(cli_args.seed)

    if cli_args.dry_run:
        run_dry_run(cli_args, faker, random_gen)
    else:
        try:
            asyncio.run(seed_live(cli_args, faker, random_gen))
        except httpx.ConnectError:
            print(
                f"[ERROR] Could not connect to StockSense at {cli_args.url}.\n"
                "Start the stack first (`docker compose up --build -d`) or pass `--dry-run` to preview payloads.",
                file=sys.stderr,
            )
            sys.exit(1)
