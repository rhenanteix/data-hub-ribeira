import hashlib
import hmac
import json
import uuid
from datetime import datetime, timedelta
from dataclasses import dataclass
from typing import Any

import httpx
import orjson
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ..core.database import SessionLocal
from ..security.audit import log_audit_event, AuditEvent


@dataclass
class WebhookDeliveryResult:
    delivery_id: int
    success: bool
    status_code: int | None
    error_message: str | None


async def create_webhook_subscription(
    name: str,
    url: str,
    events: list[str],
    secret: str | None = None,
    headers: dict[str, str] | None = None,
    retry_policy: dict[str, Any] | None = None,
    owner_type: str = "user",
    owner_id: str = "system",
) -> int:
    if not secret:
        secret = uuid.uuid4().hex

    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO access.webhook_subscriptions
                (name, url, events, secret, headers, retry_policy, owner_type, owner_id)
                VALUES (:name, :url, :events, :secret, :headers, :retry_policy, :owner_type, :owner_id)
                RETURNING id
            """),
            {
                "name": name,
                "url": url,
                "events": orjson.dumps(events).decode(),
                "secret": secret,
                "headers": orjson.dumps(headers or {}).decode(),
                "retry_policy": orjson.dumps(retry_policy or {"max_retries": 3, "retry_delay_seconds": 60, "exponential_backoff": True}).decode(),
                "owner_type": owner_type,
                "owner_id": owner_id,
            },
        )
        await session.commit()
        return result.scalar()


async def list_webhook_subscriptions(
    owner_type: str | None = None,
    owner_id: str | None = None,
    is_active: bool | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    conditions = []
    params = {"limit": limit, "offset": offset}

    if owner_type:
        conditions.append("owner_type = :owner_type")
        params["owner_type"] = owner_type
    if owner_id:
        conditions.append("owner_id = :owner_id")
        params["owner_id"] = owner_id
    if is_active is not None:
        conditions.append("is_active = :is_active")
        params["is_active"] = is_active

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM access.webhook_subscriptions
                {where_clause}
                ORDER BY created_at DESC
                LIMIT :limit OFFSET :offset
            """),
            params,
        )
        return [dict(row._mapping) for row in result]


async def trigger_webhook(
    event_type: str,
    payload: dict[str, Any],
    correlation_id: str | None = None,
) -> list[WebhookDeliveryResult]:
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                SELECT * FROM access.webhook_subscriptions
                WHERE is_active = true AND :event_type = ANY(events::text[])
            """),
            {"event_type": event_type},
        )
        subscriptions = [dict(row._mapping) for row in result]

    results = []
    for sub in subscriptions:
        delivery_result = await _deliver_webhook(sub, event_type, payload, correlation_id)
        results.append(delivery_result)

    return results


async def _deliver_webhook(
    subscription: dict[str, Any],
    event_type: str,
    payload: dict[str, Any],
    correlation_id: str | None = None,
    attempt: int = 1,
) -> WebhookDeliveryResult:
    delivery_id = None
    async with SessionLocal() as session:
        result = await session.execute(
            text("""
                INSERT INTO access.webhook_deliveries
                (subscription_id, event_type, payload, attempt, status)
                VALUES (:sid, :event_type, :payload, :attempt, 'pending')
                RETURNING id
            """),
            {
                "sid": subscription["id"],
                "event_type": event_type,
                "payload": orjson.dumps(payload).decode(),
                "attempt": attempt,
            },
        )
        delivery_id = result.scalar()
        await session.commit()

    secret = subscription["secret"]
    headers = subscription["headers"] or {}
    headers.update({
        "Content-Type": "application/json",
        "X-Webhook-Event": event_type,
        "X-Webhook-Delivery": str(delivery_id),
        "X-Webhook-Timestamp": datetime.utcnow().isoformat(),
    })
    if correlation_id:
        headers["X-Webhook-Correlation-ID"] = correlation_id

    body = orjson.dumps({
        "event": event_type,
        "timestamp": datetime.utcnow().isoformat(),
        "data": payload,
    })

    if secret:
        signature = hmac.new(
            secret.encode(),
            body,
            hashlib.sha256,
        ).hexdigest()
        headers["X-Webhook-Signature"] = f"sha256={signature}"

    retry_policy = subscription["retry_policy"] or {}
    max_retries = retry_policy.get("max_retries", 3)
    base_delay = retry_policy.get("retry_delay_seconds", 60)
    exponential = retry_policy.get("exponential_backoff", True)

    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.post(
                subscription["url"],
                content=body,
                headers=headers,
            )

        async with SessionLocal() as session:
            await session.execute(
                text("""
                    UPDATE access.webhook_deliveries
                    SET status = 'delivered', response_status = :status, response_body = :body,
                        delivered_at = now()
                    WHERE id = :id
                """),
                {"status": response.status_code, "body": response.text[:1000], "id": delivery_id},
            )
            await session.execute(
                text("UPDATE access.webhook_subscriptions SET last_triggered_at = now(), failure_count = 0 WHERE id = :id"),
                {"id": subscription["id"]},
            )
            await session.commit()

        return WebhookDeliveryResult(
            delivery_id=delivery_id,
            success=200 <= response.status_code < 300,
            status_code=response.status_code,
            error_message=None if 200 <= response.status_code < 300 else f"HTTP {response.status_code}",
        )

    except Exception as e:
        error_msg = str(e)
        will_retry = attempt <= max_retries

        async with SessionLocal() as session:
            if will_retry:
                await session.execute(
                    text("""
                        UPDATE access.webhook_deliveries
                        SET status = 'retrying', error_message = :error
                        WHERE id = :id
                    """),
                    {"error": error_msg, "id": delivery_id},
                )
                delay = base_delay * (2 ** (attempt - 1)) if exponential else base_delay
                await session.execute(
                    text("""
                        UPDATE access.webhook_subscriptions
                        SET failure_count = failure_count + 1
                        WHERE id = :id
                    """),
                    {"id": subscription["id"]},
                )
                await session.commit()

                import asyncio
                await asyncio.sleep(delay)
                return await _deliver_webhook(subscription, event_type, payload, correlation_id, attempt + 1)
            else:
                await session.execute(
                    text("""
                        UPDATE access.webhook_deliveries
                        SET status = 'failed', error_message = :error
                        WHERE id = :id
                    """),
                    {"error": error_msg, "id": delivery_id},
                )
                await session.execute(
                    text("UPDATE access.webhook_subscriptions SET failure_count = failure_count + 1 WHERE id = :id"),
                    {"id": subscription["id"]},
                )
                await session.commit()

                return WebhookDeliveryResult(
                    delivery_id=delivery_id,
                    success=False,
                    status_code=None,
                    error_message=error_msg,
                )


async def get_webhook_deliveries(
    subscription_id: int | None = None,
    event_type: str | None = None,
    status: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    conditions = []
    params = {"limit": limit, "offset": offset}

    if subscription_id:
        conditions.append("subscription_id = :sid")
        params["sid"] = subscription_id
    if event_type:
        conditions.append("event_type = :event_type")
        params["event_type"] = event_type
    if status:
        conditions.append("status = :status")
        params["status"] = status

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    async with SessionLocal() as session:
        result = await session.execute(
            text(f"""
                SELECT * FROM access.webhook_deliveries
                {where_clause}
                ORDER BY created_at DESC
                LIMIT :limit OFFSET :offset
            """),
            params,
        )
        return [dict(row._mapping) for row in result]