from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from psycopg_pool import AsyncConnectionPool

from app import __version__
from app.db import get_pool
from app.schemas import SimulationRequest
from app.services import catalog, movements, orders

router = APIRouter(prefix="/api", tags=["Dashboard & Health"])


@router.get("/health", summary="Liveness + DB connectivity + ledger reconciliation audit")
async def health(pool: AsyncConnectionPool = Depends(get_pool)):
    try:
        async with pool.connection() as conn:
            cur = await conn.execute("SELECT version() AS v, NOW() AS now")
            db = await cur.fetchone()
            ledger = await movements.reconcile(conn)
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(
            status_code=503,
            content={"status": "down", "database": "unreachable", "error": f"{type(exc).__name__}: {exc}"},
        )
    stats = pool.get_stats()
    return {
        "status": "ok" if ledger["reconciled"] else "degraded",
        "version": __version__,
        "database": "up",
        "db_version": db["v"].split(",")[0],
        "db_time": db["now"],
        "pool": {"size": stats.get("pool_size"), "available": stats.get("pool_available"),
                 "max": stats.get("pool_max"), "waiting": stats.get("requests_waiting", 0)},
        "ledger": ledger,
    }


@router.get("/dashboard/summary", summary="Global & per-warehouse KPIs, inventory and open alerts")
async def dashboard_summary(pool: AsyncConnectionPool = Depends(get_pool)):
    async with pool.connection() as conn:
        return await catalog.dashboard_summary(conn)


@router.post(
    "/simulate/concurrency",
    summary="Fire N parallel orders at one SKU/warehouse and return an oversell-proof report",
)
async def simulate_concurrency(
    req: SimulationRequest | None = None, pool: AsyncConnectionPool = Depends(get_pool)
):
    return await orders.simulate_concurrency(pool, req or SimulationRequest())
