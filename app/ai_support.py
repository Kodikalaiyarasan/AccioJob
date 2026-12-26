"""Grounded AI support engine with real read-only tool calling and ops delay classification.

Supports optional Gemini/OpenAI LLM orchestration with strict status-grounding verification,
plus a zero-hallucination deterministic tool-calling agent when no external LLM key is set.
"""

from __future__ import annotations

import re
import time
from typing import Any, Optional

import httpx

from app.config import Settings
from app.db import Database
from app.geo import SpatialLocationStore, estimate_order_eta

ORDER_ID_PATTERN = re.compile(r"\bord_[a-zA-Z0-9]{4,32}\b")

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "get_order_details",
        "description": "Fetch authoritative order status, payment status, total, timestamps, and assigned rider from the database.",
        "parameters": {"order_id": "string"},
    },
    {
        "name": "get_order_timeline",
        "description": "Fetch chronological status transitions and audit history for an order.",
        "parameters": {"order_id": "string"},
    },
    {
        "name": "get_rider_location_and_eta",
        "description": "Fetch live rider GPS coordinates, online status, distance remaining, and computed ETA.",
        "parameters": {"order_id": "string"},
    },
    {
        "name": "get_dispatch_attempts",
        "description": "Fetch dispatch offers, timeouts, declines, batching metadata, and fencing tokens for an order.",
        "parameters": {"order_id": "string"},
    },
    {
        "name": "classify_delay_reason",
        "description": "Run deterministic ops diagnostics to classify why an order may be delayed.",
        "parameters": {"order_id": "string"},
    },
]


def _fmt_duration(seconds: float) -> str:
    sec = max(0, int(round(seconds)))
    if sec < 60:
        return f"{sec}s"
    mins, rem = divmod(sec, 60)
    if mins < 60:
        return f"{mins}m {rem}s" if rem else f"{mins}m"
    hrs, mins = divmod(mins, 60)
    return f"{hrs}h {mins}m"


class SupportAgent:
    """Executes grounded tool calls against live Tomato state and classifies delay causes."""

    def __init__(
        self,
        *,
        db: Database,
        location_store: SpatialLocationStore,
        settings: Settings,
    ) -> None:
        self.db = db
        self.location_store = location_store
        self.settings = settings

    # ------------------------------------------------------------ Tool impls
    def tool_get_order_details(self, order_id: str) -> dict[str, Any]:
        order = self.db.get_order(order_id)
        if order is None:
            return {"found": False, "order_id": order_id}
        now = time.time()
        return {
            "found": True,
            "order_id": order["id"],
            "status": order["status"],
            "payment_status": order["payment_status"],
            "total": order["total"],
            "currency": order["currency"],
            "restaurant_id": order["restaurant_id"],
            "customer_id": order["customer_id"],
            "assigned_rider_id": order["assigned_rider_id"],
            "surge_multiplier": order["surge_multiplier"],
            "batch_id": order["batch_id"],
            "cancel_reason": order["cancel_reason"],
            "dispatch_attempts": order["dispatch_attempts"],
            "age_seconds": round(max(0.0, now - float(order["placed_at"])), 1),
            "placed_at": order["placed_at"],
            "accepted_at": order["accepted_at"],
            "ready_at": order["ready_at"],
            "assigned_at": order["assigned_at"],
            "picked_up_at": order["picked_up_at"],
            "delivered_at": order["delivered_at"],
            "cancelled_at": order["cancelled_at"],
        }

    def tool_get_order_timeline(self, order_id: str) -> dict[str, Any]:
        history = self.db.get_order_history(order_id)
        return {
            "order_id": order_id,
            "event_count": len(history),
            "events": [
                {
                    "from_status": h["from_status"],
                    "to_status": h["to_status"],
                    "actor_role": h["actor_role"],
                    "reason": h["reason"],
                    "created_at": h["created_at"],
                }
                for h in history
            ],
        }

    def tool_get_rider_location_and_eta(self, order_id: str) -> dict[str, Any]:
        order = self.db.get_order(order_id)
        if order is None:
            return {"found": False, "order_id": order_id}
        rider_id = order["assigned_rider_id"]
        loc = self.location_store.get(rider_id) if rider_id else None
        eta_sec, to_pickup_km, remaining_km = estimate_order_eta(
            status=order["status"],
            pickup_lat=order["pickup_lat"],
            pickup_lng=order["pickup_lng"],
            dropoff_lat=order["dropoff_lat"],
            dropoff_lng=order["dropoff_lng"],
            rider_lat=loc.lat if loc else None,
            rider_lng=loc.lng if loc else None,
            speed_kmh=self.settings.avg_rider_speed_kmh,
            pickup_handoff_seconds=self.settings.pickup_handoff_seconds,
            prep_time_estimate_seconds=self.settings.prep_time_estimate_seconds,
        )
        return {
            "order_id": order_id,
            "status": order["status"],
            "rider_id": rider_id,
            "rider_online": bool(loc.online) if loc else False,
            "rider_location": {"lat": loc.lat, "lng": loc.lng} if loc else None,
            "rider_last_ping_age_seconds": (
                round(max(0.0, time.time() - loc.last_seen_at), 1) if loc else None
            ),
            "eta_seconds": eta_sec,
            "rider_to_pickup_km": to_pickup_km,
            "remaining_km": remaining_km,
        }

    def tool_get_dispatch_attempts(self, order_id: str) -> dict[str, Any]:
        offers = self.db.get_order_offers(order_id)
        counts: dict[str, int] = {}
        for o in offers:
            st = o["status"]
            counts[st] = counts.get(st, 0) + 1
        return {
            "order_id": order_id,
            "total_offers": len(offers),
            "counts_by_status": counts,
            "recent_offers": [
                {
                    "offer_id": o["offer_id"],
                    "rider_id": o["rider_id"],
                    "status": o["status"],
                    "distance_km": o["distance_km"],
                    "is_batched": bool(o["is_batched"]),
                    "fencing_token": o["fencing_token"],
                    "created_at": o["created_at"],
                    "expires_at": o["expires_at"],
                }
                for o in offers[-5:]
            ],
        }

    def tool_classify_delay_reason(self, order_id: str) -> dict[str, Any]:
        order = self.db.get_order(order_id)
        if order is None:
            return {
                "code": "ORDER_NOT_FOUND",
                "label": "Order not found",
                "severity": "info",
                "confidence": 1.0,
                "evidence": [f"No order record exists with id '{order_id}'"],
                "recommended_action": "Ask the customer to confirm their order ID.",
            }
        now = time.time()
        status = order["status"]
        offers = self.db.get_order_offers(order_id)
        expired_or_declined = sum(1 for o in offers if o["status"] in {"EXPIRED", "DECLINED"})
        pending_offers = sum(1 for o in offers if o["status"] == "PENDING" and o["expires_at"] > now)
        rider_id = order["assigned_rider_id"]
        loc = self.location_store.get(rider_id) if rider_id else None

        if status == "DELIVERED":
            total_time = float(order["delivered_at"] or now) - float(order["placed_at"])
            return {
                "code": "COMPLETED",
                "label": "Order delivered",
                "severity": "none",
                "confidence": 1.0,
                "evidence": [f"Order status is DELIVERED (total fulfilment {_fmt_duration(total_time)})."],
                "recommended_action": "No action required.",
            }

        if status == "CANCELLED":
            reason = order.get("cancel_reason") or "no cancellation reason recorded"
            return {
                "code": "ORDER_CANCELLED",
                "label": "Order cancelled",
                "severity": "info",
                "confidence": 1.0,
                "evidence": [f"Order status is CANCELLED ({reason})."],
                "recommended_action": "Confirm refund status if payment was collected.",
            }

        if status == "PLACED":
            wait = now - float(order["placed_at"])
            if order["payment_status"] != "PAID":
                return {
                    "code": "AWAITING_PAYMENT",
                    "label": "Awaiting payment confirmation",
                    "severity": "warning" if wait > 120 else "low",
                    "confidence": 0.99,
                    "evidence": [
                        f"Order is PLACED with payment_status={order['payment_status']} for {_fmt_duration(wait)}.",
                        "Restaurant cannot accept order until payment webhook succeeds.",
                    ],
                    "recommended_action": "Check payment provider webhook delivery or prompt customer to retry payment.",
                }
            return {
                "code": "RESTAURANT_ACCEPT_WAIT",
                "label": "Waiting for restaurant acceptance",
                "severity": "warning" if wait > 180 else "low",
                "confidence": 0.9,
                "evidence": [f"Payment is PAID; waiting {_fmt_duration(wait)} for restaurant acceptance."],
                "recommended_action": "Ping restaurant tablet to accept the order.",
            }

        if status == "ACCEPTED":
            prep_wait = now - float(order["accepted_at"] or order["placed_at"])
            if prep_wait > 720:
                return {
                    "code": "RESTAURANT_PREP_DELAY",
                    "label": "Restaurant preparation delay",
                    "severity": "high",
                    "confidence": 0.93,
                    "evidence": [
                        f"Order has been ACCEPTED for {_fmt_duration(prep_wait)} without being marked READY.",
                        "Expected prep SLA threshold is 12m.",
                    ],
                    "recommended_action": "Contact restaurant to update prep time and inform customer.",
                }
            return {
                "code": "NO_DELAY",
                "label": "On track — being prepared",
                "severity": "none",
                "confidence": 0.92,
                "evidence": [f"Order is ACCEPTED and preparing for {_fmt_duration(prep_wait)} (within SLA)."],
                "recommended_action": "Monitor until marked READY.",
            }

        if status == "READY":
            ready_wait = now - float(order["ready_at"] or order["updated_at"])
            if not rider_id:
                if expired_or_declined >= 2:
                    return {
                        "code": "OFFER_TIMEOUT_CASCADE",
                        "label": "Rider offer timeout/decline cascade",
                        "severity": "high",
                        "confidence": 0.96,
                        "evidence": [
                            f"Order has been READY for {_fmt_duration(ready_wait)} with no rider assigned.",
                            f"{expired_or_declined} previous dispatch offer(s) expired or were declined.",
                            f"{pending_offers} active pending offer(s) right now.",
                        ],
                        "recommended_action": "Expand dispatch radius, boost surge incentive, or alert zone ops.",
                    }
                if pending_offers == 0 and ready_wait > 45:
                    return {
                        "code": "NO_RIDER_AVAILABLE",
                        "label": "No available rider in zone",
                        "severity": "high",
                        "confidence": 0.95,
                        "evidence": [
                            f"Order is READY for {_fmt_duration(ready_wait)} with 0 assigned riders and 0 active offers.",
                            f"Zone surge multiplier is {order['surge_multiplier']}x.",
                        ],
                        "recommended_action": "Increase surge multiplier or wait for nearby riders to free capacity.",
                    }
                return {
                    "code": "DISPATCHING",
                    "label": "Dispatching nearest rider",
                    "severity": "low",
                    "confidence": 0.9,
                    "evidence": [
                        f"Order is READY for {_fmt_duration(ready_wait)} with {pending_offers} pending offer(s).",
                    ],
                    "recommended_action": "Wait for rider acceptance (30s offer window).",
                }

            # Rider is assigned, not yet picked up
            if loc is not None and not loc.online:
                age = now - loc.last_seen_at
                return {
                    "code": "RIDER_OFFLINE",
                    "label": "Assigned rider went offline",
                    "severity": "critical",
                    "confidence": 0.97,
                    "evidence": [
                        f"Assigned rider {rider_id} has not sent a GPS ping for {_fmt_duration(age)} (>60s offline threshold).",
                    ],
                    "recommended_action": "Contact rider immediately or trigger ops reassignment.",
                }
            pickup_wait = now - float(order["assigned_at"] or order["ready_at"] or now)
            if pickup_wait > 300:
                return {
                    "code": "RIDER_PICKUP_DELAY",
                    "label": "Rider delayed arriving for pickup",
                    "severity": "high",
                    "confidence": 0.91,
                    "evidence": [
                        f"Rider {rider_id} assigned {_fmt_duration(pickup_wait)} ago and order is still READY (not yet PICKED_UP).",
                    ],
                    "recommended_action": "Check rider movement and call rider if stationary.",
                }
            return {
                "code": "NO_DELAY",
                "label": "Rider heading to restaurant",
                "severity": "none",
                "confidence": 0.92,
                "evidence": [
                    f"Rider {rider_id} was assigned {_fmt_duration(pickup_wait)} ago and is heading to pickup.",
                ],
                "recommended_action": "No action needed; track live ETA.",
            }

        if status == "PICKED_UP":
            transit = now - float(order["picked_up_at"] or order["updated_at"])
            if loc is not None and not loc.online:
                age = now - loc.last_seen_at
                return {
                    "code": "RIDER_OFFLINE",
                    "label": "Assigned rider GPS signal lost",
                    "severity": "critical",
                    "confidence": 0.97,
                    "evidence": [
                        f"Order is PICKED_UP, but rider {rider_id} has been silent for {_fmt_duration(age)}.",
                    ],
                    "recommended_action": "Reach out to rider by phone and verify delivery status.",
                }
            if transit > 1500:
                return {
                    "code": "TRAFFIC_TRANSIT_DELAY",
                    "label": "In-transit / traffic delay",
                    "severity": "high",
                    "confidence": 0.88,
                    "evidence": [
                        f"Order has been PICKED_UP for {_fmt_duration(transit)} (over 25m transit threshold).",
                    ],
                    "recommended_action": "Share updated live ETA with customer.",
                }
            return {
                "code": "NO_DELAY",
                "label": "Out for delivery on time",
                "severity": "none",
                "confidence": 0.93,
                "evidence": [
                    f"Order was PICKED_UP {_fmt_duration(transit)} ago and rider {rider_id or 'unknown'} is en route.",
                ],
                "recommended_action": "No action needed; track live ETA.",
            }

        return {
            "code": "NO_DELAY",
            "label": "Normal",
            "severity": "none",
            "confidence": 0.5,
            "evidence": [f"Current order status: {status}"],
            "recommended_action": "Monitor order.",
        }

    # ------------------------------------------------------- Main Ask Flow
    async def ask(
        self,
        *,
        question: str,
        order_id: Optional[str],
        actor_id: str,
        actor_role: str,
    ) -> dict[str, Any]:
        resolved_order_id = order_id
        if not resolved_order_id:
            m = ORDER_ID_PATTERN.search(question)
            if m:
                resolved_order_id = m.group(0)

        # If customer doesn't specify an order ID, use their most recent order
        if not resolved_order_id and actor_role == "customer":
            recent = self.db.list_orders(customer_id=actor_id, limit=1)
            if recent:
                resolved_order_id = recent[0]["id"]

        if not resolved_order_id:
            return {
                "answer": "Please provide an order ID (for example `ord_...`) so I can look up your real-time order status without guessing.",
                "order_id": None,
                "order_status": None,
                "delay_classification": None,
                "tool_calls": [],
                "grounded": True,
                "provider": "deterministic-tool-agent",
            }

        # Execute real read-only tools and capture full auditable trace
        tool_calls: list[dict[str, Any]] = []
        details = self.tool_get_order_details(resolved_order_id)
        tool_calls.append(
            {"tool": "get_order_details", "arguments": {"order_id": resolved_order_id}, "result": details}
        )

        if not details.get("found"):
            return {
                "answer": f"I could not find any order with ID '{resolved_order_id}'. I cannot report a status for an order that does not exist in our system.",
                "order_id": resolved_order_id,
                "order_status": None,
                "delay_classification": self.tool_classify_delay_reason(resolved_order_id),
                "tool_calls": tool_calls,
                "grounded": True,
                "provider": "deterministic-tool-agent",
            }

        # Ownership enforcement (prevent leaking another user's order data)
        if actor_role == "customer" and details["customer_id"] != actor_id:
            return {
                "answer": "You do not have permission to view details for this order.",
                "order_id": resolved_order_id,
                "order_status": None,
                "delay_classification": None,
                "tool_calls": [{"tool": "authz_check", "arguments": {"order_id": resolved_order_id}, "result": {"allowed": False}}],
                "grounded": True,
                "provider": "deterministic-tool-agent",
            }
        if actor_role == "restaurant" and details["restaurant_id"] != actor_id:
            return {
                "answer": "You do not have permission to view orders for another restaurant.",
                "order_id": resolved_order_id,
                "order_status": None,
                "delay_classification": None,
                "tool_calls": [{"tool": "authz_check", "arguments": {"order_id": resolved_order_id}, "result": {"allowed": False}}],
                "grounded": True,
                "provider": "deterministic-tool-agent",
            }

        timeline = self.tool_get_order_timeline(resolved_order_id)
        tracking = self.tool_get_rider_location_and_eta(resolved_order_id)
        dispatch_info = self.tool_get_dispatch_attempts(resolved_order_id)
        delay = self.tool_classify_delay_reason(resolved_order_id)

        tool_calls.extend(
            [
                {"tool": "get_order_timeline", "arguments": {"order_id": resolved_order_id}, "result": timeline},
                {"tool": "get_rider_location_and_eta", "arguments": {"order_id": resolved_order_id}, "result": tracking},
                {"tool": "get_dispatch_attempts", "arguments": {"order_id": resolved_order_id}, "result": dispatch_info},
                {"tool": "classify_delay_reason", "arguments": {"order_id": resolved_order_id}, "result": delay},
            ]
        )

        # Build strictly grounded deterministic answer first
        deterministic_answer = self._compose_grounded_answer(question, details, tracking, dispatch_info, delay)
        provider = "deterministic-tool-agent"
        final_answer = deterministic_answer

        # Optional LLM polishing if API key is configured (always verified to contain exact real status)
        if self.settings.openai_api_key:
            llm_ans = await self._polish_with_openai(question, details, tracking, dispatch_info, delay)
            if llm_ans and details["status"] in llm_ans.upper():
                final_answer = llm_ans
                provider = "openai"
        elif self.settings.gemini_api_key:
            llm_ans = await self._polish_with_gemini(question, details, tracking, dispatch_info, delay)
            if llm_ans and details["status"] in llm_ans.upper():
                final_answer = llm_ans
                provider = "gemini"

        return {
            "answer": final_answer,
            "order_id": resolved_order_id,
            "order_status": details["status"],
            "eta_seconds": tracking.get("eta_seconds"),
            "rider_id": details.get("assigned_rider_id"),
            "delay_classification": delay,
            "tool_calls": tool_calls,
            "grounded": True,
            "provider": provider,
        }

    def _compose_grounded_answer(
        self,
        question: str,
        details: dict[str, Any],
        tracking: dict[str, Any],
        dispatch_info: dict[str, Any],
        delay: dict[str, Any],
    ) -> str:
        oid = details["order_id"]
        status = details["status"]
        pay = details["payment_status"]
        eta_sec = tracking.get("eta_seconds")
        rider_id = tracking.get("rider_id")
        rem_km = tracking.get("remaining_km")
        q_lower = question.lower()
        asking_why_late = any(k in q_lower for k in ("late", "delay", "why", "taking", "slow", "stuck", "wait"))

        parts = [f"Order {oid} is currently in status {status} (payment: {pay}, total: {details['total']} {details['currency']})."]

        if rider_id:
            online_txt = "online" if tracking.get("rider_online") else "currently offline (no ping in >60s)"
            loc = tracking.get("rider_location")
            if loc:
                parts.append(
                    f"Assigned rider {rider_id} is {online_txt} at ({loc['lat']:.5f}, {loc['lng']:.5f})"
                    + (f" with {rem_km:.2f} km remaining." if rem_km is not None else ".")
                )
            else:
                parts.append(f"Assigned rider {rider_id} is {online_txt}.")
        elif status == "READY":
            parts.append(
                f"No rider is assigned yet ({dispatch_info['total_offers']} dispatch offer(s) sent so far)."
            )

        if eta_sec is not None and status not in {"DELIVERED", "CANCELLED"}:
            parts.append(f"Estimated ETA: {_fmt_duration(eta_sec)}.")

        if asking_why_late or delay["severity"] in {"warning", "high", "critical"}:
            evidence = " ".join(delay["evidence"])
            parts.append(f"Delay diagnosis [{delay['code']}]: {delay['label']}. {evidence}")
            parts.append(f"Recommended next step: {delay['recommended_action']}")
        elif status == "DELIVERED":
            parts.append("Your order has been delivered.")
        elif status == "CANCELLED":
            parts.append(f"Reason: {details.get('cancel_reason') or 'Not specified'}.")

        return " ".join(parts)

    async def _polish_with_openai(
        self,
        question: str,
        details: dict[str, Any],
        tracking: dict[str, Any],
        dispatch_info: dict[str, Any],
        delay: dict[str, Any],
    ) -> Optional[str]:
        model = self.settings.llm_model or "gpt-4o-mini"
        prompt = (
            "You are Tomato Live support. Answer strictly using the verified tool outputs below. "
            "Include the exact order status word verbatim. Never invent any status, ETA, or rider detail.\n"
            f"Question: {question}\n"
            f"get_order_details: {details}\n"
            f"get_rider_location_and_eta: {tracking}\n"
            f"get_dispatch_attempts: {dispatch_info}\n"
            f"classify_delay_reason: {delay}"
        )
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                res = await client.post(
                    "https://api.openai.com/v1/chat/completions",
                    headers={"Authorization": f"Bearer {self.settings.openai_api_key}"},
                    json={
                        "model": model,
                        "messages": [{"role": "user", "content": prompt}],
                        "temperature": 0.0,
                        "max_tokens": 220,
                    },
                )
                if res.status_code == 200:
                    return res.json()["choices"][0]["message"]["content"].strip()
        except Exception:
            return None
        return None

    async def _polish_with_gemini(
        self,
        question: str,
        details: dict[str, Any],
        tracking: dict[str, Any],
        dispatch_info: dict[str, Any],
        delay: dict[str, Any],
    ) -> Optional[str]:
        model = self.settings.llm_model or "gemini-2.0-flash"
        prompt = (
            "You are Tomato Live support. Answer strictly using the verified tool outputs below. "
            "Include the exact order status word verbatim. Never invent any status, ETA, or rider detail.\n"
            f"Question: {question}\n"
            f"get_order_details: {details}\n"
            f"get_rider_location_and_eta: {tracking}\n"
            f"get_dispatch_attempts: {dispatch_info}\n"
            f"classify_delay_reason: {delay}"
        )
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                res = await client.post(
                    f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                    params={"key": self.settings.gemini_api_key},
                    json={"contents": [{"parts": [{"text": prompt}]}]},
                )
                if res.status_code == 200:
                    data = res.json()
                    return data["candidates"][0]["content"]["parts"][0]["text"].strip()
        except Exception:
            return None
        return None

    def classify_all_delays(self, limit: int = 100) -> dict[str, Any]:
        orders = self.db.list_orders(limit=limit)
        counts: dict[str, int] = {}
        flagged: list[dict[str, Any]] = []
        for order in orders:
            cls = self.tool_classify_delay_reason(order["id"])
            code = cls["code"]
            counts[code] = counts.get(code, 0) + 1
            if cls["severity"] in {"warning", "high", "critical"}:
                flagged.append(
                    {
                        "order_id": order["id"],
                        "status": order["status"],
                        "code": code,
                        "label": cls["label"],
                        "severity": cls["severity"],
                        "evidence": cls["evidence"],
                        "recommended_action": cls["recommended_action"],
                    }
                )
        return {
            "total_inspected": len(orders),
            "breakdown_by_reason": counts,
            "flagged_orders": flagged,
        }

