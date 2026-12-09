from typing import Literal

from fastapi import APIRouter, Depends, Query, status
from psycopg_pool import AsyncConnectionPool

from app.db import get_pool
from app.schemas import (
    InventoryOut,
    MovementCreate,
    MovementOut,
    ProductCreate,
    ProductOut,
    WarehouseCreate,
    WarehouseOut,
)
from app.services import catalog, movements

router = APIRouter(prefix="/api", tags=["Warehouses, Products & Inventory"])


@router.get("/warehouses", response_model=list[WarehouseOut], summary="List warehouses with stock stats")
async def list_warehouses(pool: AsyncConnectionPool = Depends(get_pool)):
    async with pool.connection() as conn:
        return await catalog.list_warehouses(conn)


@router.post("/warehouses", response_model=WarehouseOut, status_code=status.HTTP_201_CREATED,
             responses={409: {"description": "Duplicate warehouse code"}})
async def create_warehouse(data: WarehouseCreate, pool: AsyncConnectionPool = Depends(get_pool)):
    async with pool.connection() as conn:
        return await catalog.create_warehouse(conn, data)


@router.get("/products", response_model=list[ProductOut], summary="List products with network-wide stock")
async def list_products(pool: AsyncConnectionPool = Depends(get_pool)):
    async with pool.connection() as conn:
        return await catalog.list_products(conn)


@router.post("/products", response_model=ProductOut, status_code=status.HTTP_201_CREATED,
             responses={409: {"description": "Duplicate SKU"}})
async def create_product(data: ProductCreate, pool: AsyncConnectionPool = Depends(get_pool)):
    async with pool.connection() as conn:
        return await catalog.create_product(conn, data)


@router.get("/inventory", response_model=list[InventoryOut], summary="Stock levels (on-hand / reserved / available)")
async def list_inventory(
    warehouse_id: int | None = None,
    product_id: int | None = None,
    low_stock_only: bool = False,
    pool: AsyncConnectionPool = Depends(get_pool),
):
    async with pool.connection() as conn:
        return await catalog.list_inventory(conn, warehouse_id, product_id, low_stock_only)


@router.post(
    "/movements",
    response_model=MovementOut,
    status_code=status.HTTP_201_CREATED,
    summary="Record IN (restock), OUT (write-off) or signed ADJUSTMENT",
    responses={409: {"description": "Would push on_hand below reserved"}, 404: {"description": "Unknown ref"}},
)
async def create_movement(data: MovementCreate, pool: AsyncConnectionPool = Depends(get_pool)):
    return await movements.record_movement(pool, data)


@router.get("/movements", response_model=list[MovementOut], summary="Immutable audit ledger of stock changes")
async def list_movements(
    warehouse_id: int | None = None,
    product_id: int | None = None,
    movement_type: Literal["IN", "OUT", "ADJUSTMENT", "TRANSFER_IN", "TRANSFER_OUT"] | None = None,
    limit: int = Query(200, ge=1, le=2000),
    pool: AsyncConnectionPool = Depends(get_pool),
):
    async with pool.connection() as conn:
        return await movements.list_movements(conn, warehouse_id, product_id, movement_type, limit)
