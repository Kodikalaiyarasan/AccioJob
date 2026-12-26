"""Pydantic v2 request/response models for crisp OpenAPI docs at /docs."""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator


class LatLng(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0, examples=[12.9716])
    lng: float = Field(..., ge=-180.0, le=180.0, examples=[77.5946])


class RegisterRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=160, examples=["alice@tomato.live"])
    password: str = Field(..., min_length=6, max_length=128, examples=["StrongPass123!"])
    name: str = Field(..., min_length=1, max_length=120, examples=["Alice"])
    role: Literal["customer", "restaurant", "rider", "admin"] = Field(..., examples=["customer"])
    capacity: int = Field(default=2, ge=1, le=5, description="Carry capacity (riders only)")
    location: Optional[LatLng] = Field(default=None, description="Optional restaurant/rider starting coordinate")


class LoginRequest(BaseModel):
    email: str = Field(..., examples=["alice@tomato.live"])
    password: str = Field(..., examples=["StrongPass123!"])


class OrderItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=120, examples=["Hyderabadi Biryani"])
    qty: int = Field(default=1, ge=1, le=50, examples=[1])
    price: float = Field(..., gt=0, le=100_000, examples=[299.0])


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(..., min_length=1, max_length=100, examples=["rst_1234567890"])
    items: list[OrderItem] = Field(..., min_length=1)
    dropoff: Optional[LatLng] = Field(
        default=None,
        description="Delivery location; defaults slightly offset from restaurant if omitted",
    )
    pickup: Optional[LatLng] = Field(
        default=None,
        description="Optional override pickup coordinate",
    )
    notes: Optional[str] = Field(default=None, max_length=500)
    currency: str = Field(default="INR", max_length=8)


class OrderStatusUpdateRequest(BaseModel):
    status: str = Field(..., examples=["READY"])
    reason: Optional[str] = Field(default=None, max_length=300)


class RiderLocationRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0, examples=[12.9718])
    lng: float = Field(..., ge=-180.0, le=180.0, examples=[77.5948])
    heading: float = Field(default=0.0, ge=0.0, le=360.0)
    speed_kmh: float = Field(default=24.0, ge=0.0, le=150.0)
    timestamp: Optional[float] = Field(
        default=None,
        description="Optional client epoch seconds (server clamps future timestamps)",
    )


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=3, ge=0, le=500)
    restaurants: int = Field(default=1, ge=0, le=100)
    customers: int = Field(default=1, ge=0, le=200)
    near: LatLng = Field(default_factory=lambda: LatLng(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=10)


class SupportAskRequest(BaseModel):
    question: str = Field(..., min_length=2, max_length=600, examples=["Where is my order?"])
    order_id: Optional[str] = Field(default=None, max_length=100, examples=["ord_abc123def456"])

    @field_validator("question")
    @classmethod
    def strip_question(cls, v: str) -> str:
        s = v.strip()
        if len(s) < 2:
            raise ValueError("Question must be at least 2 characters")
        return s


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)
    request_id: str


class ErrorResponse(BaseModel):
    error: ErrorDetail

