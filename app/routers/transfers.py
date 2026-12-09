from typing import Literal

from fastapi import APIRouter, Depends, Query, status
from psycopg_pool import AsyncConnectionPool

from app.db import get_pool
from app.schemas import AlertOut, TransferCreate, TransferOut
from app.services import alerts, transfers

router = APIRouter(prefix="/api", tags=["Transfers & Alerts"])


@router.post(
    "/transfers",
    response_model=TransferOut,
    status_code=status.HTTP_201_CREATED,
    summary="Atomic, deadlock-free warehouse-to-warehouse transfer",
    responses={409: {"description": "Insufficient stock at source"}, 422: {"description": "Same warehouse / invalid qty"}},
)
async def create_transfer(data: TransferCreate, pool: AsyncConnectionPool = Depends(get_pool)):
    return await transfers.create_transfer(pool, data)


@router.get("/transfers", response_model=list[TransferOut], summary="Transfer log")
async def list_transfers(
    warehouse_id: int | None = None,
    status_filter: Literal["COMPLETED", "FAILED"] | None = Query(None, alias="status"),
    limit: int = Query(200, ge=1, le=2000),
    pool: AsyncConnectionPool = Depends(get_pool),
):
    async with pool.connection() as conn:
        return await transfers.list_transfers(conn, warehouse_id, status_filter, limit)


@router.get("/alerts", response_model=list[AlertOut], summary="Low-stock alerts")
async def list_alerts(
    status_filter: Literal["active", "resolved", "all"] = Query("active", alias="status"),
    warehouse_id: int | None = None,
    limit: int = Query(200, ge=1, le=2000),
    pool: AsyncConnectionPool = Depends(get_pool),
):
    async with pool.connection() as conn:
        return await alerts.list_alerts(conn, status_filter, warehouse_id, limit)
