"""Order state machine with strict legal transitions, role permissions, and payment gate."""

from __future__ import annotations

from typing import Optional

from app.errors import AppError

ORDER_STATUSES = {
    "PLACED",
    "ACCEPTED",
    "READY",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
}

TERMINAL_STATUSES = {"DELIVERED", "CANCELLED"}

# Strict adjacency map: only transitions listed here are legal.
ALLOWED_TRANSITIONS: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},  # Cannot cancel once food is picked up by rider
    "DELIVERED": set(),
    "CANCELLED": set(),
}

# Which roles may trigger each transition via POST /api/orders/:id/status
TRANSITION_ROLES: dict[tuple[str, str], set[str]] = {
    ("PLACED", "ACCEPTED"): {"restaurant", "admin"},
    ("ACCEPTED", "READY"): {"restaurant", "admin"},
    ("READY", "PICKED_UP"): {"rider", "admin"},
    ("PICKED_UP", "DELIVERED"): {"rider", "admin"},
    ("PLACED", "CANCELLED"): {"customer", "restaurant", "admin"},
    ("ACCEPTED", "CANCELLED"): {"customer", "restaurant", "admin"},
    ("READY", "CANCELLED"): {"restaurant", "admin"},
}


def normalize_status(raw: str) -> str:
    status = raw.strip().upper()
    if status not in ORDER_STATUSES:
        raise AppError(
            422,
            "INVALID_STATUS",
            f"Unknown order status '{raw}'",
            {"allowed_statuses": sorted(ORDER_STATUSES)},
        )
    return status


def validate_transition(
    *,
    current_status: str,
    target_status: str,
    actor_role: str,
    actor_id: str,
    payment_status: str,
    customer_id: str,
    restaurant_id: str,
    assigned_rider_id: Optional[str],
    require_payment_for_accept: bool = True,
) -> None:
    """Validate FSM transition, payment precondition, role, and ownership."""
    allowed_next = ALLOWED_TRANSITIONS.get(current_status, set())
    if target_status not in allowed_next:
        raise AppError(
            409,
            "INVALID_TRANSITION",
            f"Cannot transition order from {current_status} to {target_status}",
            {
                "from_status": current_status,
                "to_status": target_status,
                "allowed": sorted(allowed_next),
            },
        )

    # M6: Payment must succeed before an order can be accepted.
    if target_status == "ACCEPTED" and require_payment_for_accept and payment_status != "PAID":
        raise AppError(
            409,
            "PAYMENT_REQUIRED",
            "Order cannot be accepted until payment succeeds",
            {"payment_status": payment_status, "order_status": current_status},
        )

    permitted_roles = TRANSITION_ROLES.get((current_status, target_status), set())
    if actor_role not in permitted_roles:
        raise AppError(
            403,
            "FORBIDDEN",
            f"Role '{actor_role}' cannot transition order from {current_status} to {target_status}",
            {"required_roles": sorted(permitted_roles), "actual_role": actor_role},
        )

    # Ownership guards (admin bypasses)
    if actor_role == "customer" and actor_id != customer_id:
        raise AppError(403, "FORBIDDEN", "Customer can only act on their own orders")
    if actor_role == "restaurant" and actor_id != restaurant_id:
        raise AppError(403, "FORBIDDEN", "Restaurant can only act on its own orders")
    if actor_role == "rider":
        if not assigned_rider_id:
            raise AppError(
                409,
                "RIDER_NOT_ASSIGNED",
                f"Cannot mark order {target_status} before a rider is assigned",
            )
        if actor_id != assigned_rider_id:
            raise AppError(
                403,
                "FORBIDDEN",
                "Only the assigned rider can update pickup/delivery status",
            )

