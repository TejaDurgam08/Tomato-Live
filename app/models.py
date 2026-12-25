"""Pydantic request and response models for Tomato Delivery API."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator


class LatLng(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)


class OrderItem(BaseModel):
    name: str = Field(default="Menu Item", min_length=1, max_length=200)
    quantity: int = Field(default=1, ge=1, le=100)
    price: float = Field(default=0.0, ge=0.0)


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(..., min_length=1, max_length=128)
    items: list[OrderItem] = Field(default_factory=list)
    total: float | None = Field(default=None, ge=0.0)
    dropoff: LatLng | None = None
    delivery_location: LatLng | None = None
    pickup: LatLng | None = None

    @field_validator("items")
    @classmethod
    def validate_items_not_too_large(cls, value: list[OrderItem]) -> list[OrderItem]:
        if len(value) > 100:
            raise ValueError("Maximum 100 items per order")
        return value


OrderStatus = Literal[
    "PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"
]


class UpdateOrderStatusRequest(BaseModel):
    status: OrderStatus
    reason: str | None = Field(default=None, max_length=300)


class LocationPingRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    speed_kmh: float | None = Field(default=None, ge=0.0, le=150.0)
    heading: float | None = Field(default=None, ge=0.0, le=360.0)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=1, ge=0, le=500)
    restaurants: int = Field(default=1, ge=0, le=200)
    customers: int = Field(default=1, ge=0, le=500)
    near: LatLng = Field(default_factory=lambda: LatLng(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=10)


class PaymentWebhookData(BaseModel):
    order_id: str = Field(..., min_length=1)
    amount: float = Field(..., ge=0.0)


class PaymentWebhookRequest(BaseModel):
    id: str = Field(..., min_length=1)
    type: str = Field(..., min_length=1)
    data: PaymentWebhookData


class SupportAskRequest(BaseModel):
    order_id: str = Field(..., min_length=1)
    question: str = Field(..., min_length=1, max_length=1000)


class OrderResponse(BaseModel):
    id: str
    status: OrderStatus
    total: float
    customer_id: str
    restaurant_id: str
    assigned_rider_id: str | None = None
    payment_status: str
    items: list[dict[str, Any]]
    pickup: LatLng
    dropoff: LatLng
    surge_multiplier: float = 1.0
    batch_id: str | None = None
    eta_seconds: int | None = None
    rider_location: LatLng | None = None
    cancellation_reason: str | None = None
    created_at: float
    updated_at: float
