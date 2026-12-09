"""Pydantic v2 request / response DTOs."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

OrderStatus = Literal["PLACED", "DELIVERED", "CANCELLED"]
ManualMovementType = Literal["IN", "OUT", "ADJUSTMENT"]
MovementType = Literal["IN", "OUT", "ADJUSTMENT", "TRANSFER_IN", "TRANSFER_OUT"]


# --------------------------------------------------------------------------- #
# Requests
# --------------------------------------------------------------------------- #
class WarehouseCreate(BaseModel):
    code: str = Field(min_length=2, max_length=20, pattern=r"^[A-Za-z0-9_-]+$", examples=["WH-PEW"])
    name: str = Field(min_length=1, max_length=100, examples=["Peshawar Gateway"])
    city: str = Field(min_length=1, max_length=100, examples=["Peshawar"])
    capacity: int = Field(gt=0, examples=[3000])


class ProductCreate(BaseModel):
    sku: str = Field(min_length=2, max_length=40, pattern=r"^[A-Za-z0-9_-]+$", examples=["SKU-MSE-06"])
    name: str = Field(min_length=1, max_length=150, examples=["Ergo Wireless Mouse"])
    category: str = Field(default="General", min_length=1, max_length=80)
    unit_price: Decimal = Field(ge=0, max_digits=10, decimal_places=2, examples=[25.5])
    low_stock_threshold: int = Field(default=15, ge=0)


class MovementCreate(BaseModel):
    """IN / OUT take a positive quantity; ADJUSTMENT takes a signed non-zero delta."""

    warehouse_id: int = Field(gt=0)
    product_id: int = Field(gt=0)
    movement_type: ManualMovementType
    quantity: int = Field(examples=[50])
    note: str | None = Field(default=None, max_length=500)

    @model_validator(mode="after")
    def _check_quantity(self) -> "MovementCreate":
        if self.movement_type in ("IN", "OUT") and self.quantity <= 0:
            raise ValueError("quantity must be > 0 for IN / OUT movements")
        if self.movement_type == "ADJUSTMENT" and self.quantity == 0:
            raise ValueError("ADJUSTMENT quantity must be non-zero (signed delta)")
        return self

    @property
    def delta(self) -> int:
        return -self.quantity if self.movement_type == "OUT" else self.quantity


class OrderCreate(BaseModel):
    customer_name: str = Field(min_length=1, max_length=120, examples=["Ali Raza"])
    product_id: int = Field(gt=0, examples=[1])
    warehouse_id: int | None = Field(
        default=None, gt=0, description="Omit for auto-routing to the warehouse with the most available stock"
    )
    quantity: int = Field(gt=0, le=100_000, examples=[1])


class TransferCreate(BaseModel):
    product_id: int = Field(gt=0)
    from_warehouse_id: int = Field(gt=0)
    to_warehouse_id: int = Field(gt=0)
    quantity: int = Field(gt=0)
    note: str | None = Field(default=None, max_length=500)

    @model_validator(mode="after")
    def _distinct(self) -> "TransferCreate":
        if self.from_warehouse_id == self.to_warehouse_id:
            raise ValueError("from_warehouse_id and to_warehouse_id must differ")
        return self


class SimulationRequest(BaseModel):
    warehouse_id: int | None = Field(default=None, gt=0, description="Defaults to WH-MUX (Multan Express)")
    product_id: int | None = Field(default=None, gt=0, description="Defaults to SKU-LAP-01 (ProBook 14 Laptop)")
    concurrent_requests: int = Field(default=60, ge=1, le=500)
    quantity: int = Field(default=1, ge=1, le=1000)
    reset_available_to: int | None = Field(
        default=None, ge=0, le=100_000,
        description="Optionally post a ledger ADJUSTMENT first so available stock equals this value",
    )
    release_after: bool = Field(default=False, description="Cancel all simulated orders afterwards")


# --------------------------------------------------------------------------- #
# Responses
# --------------------------------------------------------------------------- #
class _Out(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class WarehouseOut(_Out):
    id: int
    code: str
    name: str
    city: str
    capacity: int
    on_hand: int = 0
    reserved: int = 0
    available: int = 0
    sku_count: int = 0
    stock_value: float = 0
    utilization_pct: float = 0
    created_at: datetime


class ProductOut(_Out):
    id: int
    sku: str
    name: str
    category: str
    unit_price: float
    low_stock_threshold: int
    total_on_hand: int = 0
    total_reserved: int = 0
    total_available: int = 0
    created_at: datetime


class InventoryOut(_Out):
    id: int
    warehouse_id: int
    warehouse_code: str
    warehouse_name: str
    product_id: int
    sku: str
    product_name: str
    category: str
    unit_price: float
    on_hand: int
    reserved: int
    available: int
    low_stock_threshold: int
    is_low_stock: bool
    updated_at: datetime


class MovementOut(_Out):
    id: int
    warehouse_id: int
    warehouse_code: str
    product_id: int
    sku: str
    product_name: str
    movement_type: MovementType
    quantity_delta: int
    reference_id: int | None
    note: str | None
    created_at: datetime


class OrderOut(_Out):
    id: int
    customer_name: str
    warehouse_id: int
    warehouse_code: str
    warehouse_name: str
    product_id: int
    sku: str
    product_name: str
    quantity: int
    status: OrderStatus
    idempotency_key: str | None
    order_value: float
    created_at: datetime
    updated_at: datetime
    idempotent_replay: bool = False


class TransferOut(_Out):
    id: int
    product_id: int
    sku: str
    product_name: str
    from_warehouse_id: int
    from_warehouse_code: str
    to_warehouse_id: int
    to_warehouse_code: str
    quantity: int
    status: Literal["COMPLETED", "FAILED"]
    note: str | None
    created_at: datetime


class AlertOut(_Out):
    id: int
    warehouse_id: int
    warehouse_code: str
    warehouse_name: str
    product_id: int
    sku: str
    product_name: str
    available_qty: int
    current_available: int | None
    threshold: int
    is_resolved: bool
    created_at: datetime
    resolved_at: datetime | None
