"""StockSense FastAPI application entrypoint."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from psycopg import OperationalError, errors as pg_errors
from psycopg_pool import PoolTimeout

from app import __version__, db
from app.errors import DomainError
from app.routers import dashboard, inventory, orders, transfers

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("stocksense")

STATIC_DIR = Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(_: FastAPI):
    await db.open_pool()
    yield
    await db.close_pool()


app = FastAPI(
    title="StockSense API",
    version=__version__,
    description=(
        "Concurrency-safe multi-warehouse inventory engine. Row-level locks (`SELECT ... FOR UPDATE`), "
        "DB-enforced invariants (`reserved <= on_hand`), idempotent orders (`Idempotency-Key` header), "
        "deadlock-free sorted-lock transfers and an immutable stock ledger."
    ),
    lifespan=lifespan,
)


# ----------------------------- error mapping ------------------------------ #
def _err(status: int, code: str, detail: str, **extra) -> JSONResponse:
    return JSONResponse(status_code=status, content={"detail": detail, "error": code, **extra})


@app.exception_handler(DomainError)
async def domain_error_handler(_: Request, exc: DomainError):
    return _err(exc.status_code, exc.code, exc.message, **({"context": exc.context} if exc.context else {}))


@app.exception_handler(pg_errors.CheckViolation)
async def check_violation_handler(_: Request, exc: pg_errors.CheckViolation):
    # DB-level safety net (e.g. chk_no_overselling) - should never be reached by valid flows.
    return _err(409, "invariant_violation", f"Database invariant rejected the change: {exc.diag.constraint_name}")


@app.exception_handler(pg_errors.UniqueViolation)
async def unique_violation_handler(_: Request, exc: pg_errors.UniqueViolation):
    return _err(409, "duplicate", f"Duplicate value violates {exc.diag.constraint_name}")


@app.exception_handler(pg_errors.ForeignKeyViolation)
async def fk_violation_handler(_: Request, exc: pg_errors.ForeignKeyViolation):
    return _err(404, "not_found", f"Referenced record does not exist ({exc.diag.constraint_name})")


@app.exception_handler(pg_errors.DeadlockDetected)
async def deadlock_handler(_: Request, exc: pg_errors.DeadlockDetected):
    log.error("Deadlock detected: %s", exc)
    return _err(503, "deadlock_detected", "Transaction aborted by deadlock detector; retry")


@app.exception_handler(PoolTimeout)
async def pool_timeout_handler(_: Request, exc: PoolTimeout):
    return _err(503, "db_pool_exhausted", "Database busy, please retry")


@app.exception_handler(OperationalError)
async def operational_error_handler(_: Request, exc: OperationalError):
    log.exception("Database operational error")
    return _err(503, "db_unavailable", "Database unavailable")


# -------------------------------- routes ---------------------------------- #
app.include_router(dashboard.router)
app.include_router(inventory.router)
app.include_router(orders.router)
app.include_router(transfers.router)

app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/", include_in_schema=False)
async def admin_dashboard():
    return FileResponse(STATIC_DIR / "index.html")
