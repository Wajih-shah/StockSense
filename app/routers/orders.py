from typing import Literal

from fastapi import APIRouter, Depends, Header, Query, Response, status
from psycopg_pool import AsyncConnectionPool

from app.db import get_pool
from app.schemas import OrderCreate, OrderOut
from app.services import orders

router = APIRouter(prefix="/api/orders", tags=["Orders"])


@router.post(
    "",
    response_model=OrderOut,
    status_code=status.HTTP_201_CREATED,
    summary="Place an order and reserve stock (row-locked, idempotent)",
    responses={
        200: {"description": "Idempotent replay - existing order returned, no stock touched"},
        409: {"description": "Insufficient available stock"},
        404: {"description": "Unknown product / warehouse"},
    },
)
async def place_order(
    data: OrderCreate,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", max_length=120),
    pool: AsyncConnectionPool = Depends(get_pool),
):
    order, replayed = await orders.place_order(pool, data, idempotency_key)
    if replayed:
        response.status_code = status.HTTP_200_OK
    return {**order, "idempotent_replay": replayed}


@router.get("", response_model=list[OrderOut], summary="List orders")
async def list_orders(
    status_filter: Literal["PLACED", "DELIVERED", "CANCELLED"] | None = Query(None, alias="status"),
    warehouse_id: int | None = None,
    limit: int = Query(200, ge=1, le=2000),
    pool: AsyncConnectionPool = Depends(get_pool),
):
    async with pool.connection() as conn:
        return await orders.list_orders(conn, status_filter, warehouse_id, limit)


@router.get("/{order_id}", response_model=OrderOut, summary="Get a single order")
async def get_order(order_id: int, pool: AsyncConnectionPool = Depends(get_pool)):
    async with pool.connection() as conn:
        return await orders.get_order(conn, order_id)


@router.post("/{order_id}/deliver", response_model=OrderOut, summary="PLACED -> DELIVERED (deducts on_hand & reserved)",
             responses={409: {"description": "Order is not PLACED"}})
async def deliver_order(order_id: int, pool: AsyncConnectionPool = Depends(get_pool)):
    return await orders.deliver_order(pool, order_id)


@router.post("/{order_id}/cancel", response_model=OrderOut, summary="PLACED -> CANCELLED (releases reservation)",
             responses={409: {"description": "Order is not PLACED"}})
async def cancel_order(order_id: int, pool: AsyncConnectionPool = Depends(get_pool)):
    return await orders.cancel_order(pool, order_id)
