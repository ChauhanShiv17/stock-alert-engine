import asyncio
import contextlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any

import redis.asyncio as aioredis
from dotenv import load_dotenv
from fastapi import BackgroundTasks, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import ValidationError

from api.database import close_pool, create_pool
from api.models import AlertRecord, MetricsResponse, RuleCreate, RuleRecord

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

load_dotenv()
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
UWSGI_HOST = os.getenv("UWSGI_HOST", "127.0.0.1")
UWSGI_PORT = int(os.getenv("UWSGI_PORT", 8000))
METRIC_TICKS_KEY = "metrics:ticks_processed"
METRIC_ALERTS_KEY = "metrics:alerts_fired"
METRIC_P99_KEY = "metrics:p99_ms"

app = FastAPI()
app.state.redis_client = None
app.state.db_pool = None
app.state.alert_subscriber_task = None
app.state.websockets: set[WebSocket] = set()
app.state.start_time = time.time()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage application startup and shutdown."""
    app.state.db_pool = await create_pool()
    app.state.redis_client = aioredis.from_url(REDIS_URL, encoding="utf-8", decode_responses=True)
    app.state.alert_subscriber_task = asyncio.create_task(alert_subscriber_loop(app))
    logging.info("API startup complete")
    try:
        yield
    finally:
        if app.state.alert_subscriber_task:
            app.state.alert_subscriber_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await app.state.alert_subscriber_task
        await close_pool(app.state.db_pool)
        if app.state.redis_client is not None:
            await app.state.redis_client.close()
        logging.info("API shutdown complete")


app.router.lifespan_context = lifespan


async def broadcast_alert(alert_payload: dict[str, Any]) -> None:
    """Send an alert payload to all connected websocket clients."""
    disconnected: list[WebSocket] = []
    for websocket in list(app.state.websockets):
        try:
            await websocket.send_json(alert_payload)
        except RuntimeError:
            disconnected.append(websocket)
        except Exception as exc:  # pragma: no cover
            logging.warning("Failed to broadcast alert to websocket: %s", exc)
            disconnected.append(websocket)
    for websocket in disconnected:
        app.state.websockets.discard(websocket)


async def alert_subscriber_loop(app: FastAPI) -> None:
    """Listen for alerts from Redis and broadcast them to websocket clients."""
    redis_client = app.state.redis_client
    if redis_client is None:
        return
    pubsub = redis_client.pubsub()
    await pubsub.subscribe("alerts")
    logging.info("Subscribed to Redis alerts channel")
    try:
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if not message:
                await asyncio.sleep(0.1)
                continue
            data = message.get("data")
            if isinstance(data, str):
                try:
                    alert = json.loads(data)
                except json.JSONDecodeError as exc:
                    logging.error("Invalid alert JSON from Redis: %s", exc)
                    continue
                await broadcast_alert(alert)
    except asyncio.CancelledError:
        pass
    except Exception as exc:  # pragma: no cover
        logging.exception("Alert subscriber loop failed: %s", exc)
    finally:
        await pubsub.unsubscribe("alerts")
        await pubsub.close()
        logging.info("Alert subscriber closed")


@app.get("/rules", response_model=list[RuleRecord])
async def list_rules():
    """Return all rule records from the database."""
    pool = app.state.db_pool
    if pool is None:
        raise HTTPException(status_code=500, detail="Database pool not initialized")
    async with pool.acquire() as connection:
        rows = await connection.fetch(
            "SELECT id, symbol, condition, threshold, active, created_at FROM rules ORDER BY created_at DESC"
        )
        return [RuleRecord(**dict(row)) for row in rows]


@app.post("/rules", response_model=RuleRecord, status_code=201)
async def create_rule(rule: RuleCreate):
    """Create a new alert rule."""
    pool = app.state.db_pool
    if pool is None:
        raise HTTPException(status_code=500, detail="Database pool not initialized")
    try:
        async with pool.acquire() as connection:
            row = await connection.fetchrow(
                "INSERT INTO rules (symbol, condition, threshold) VALUES ($1, $2, $3) RETURNING id, symbol, condition, threshold, active, created_at",
                rule.symbol.strip().upper(),
                rule.condition,
                rule.threshold,
            )
        return RuleRecord(**dict(row))
    except (asyncpg.PostgresError, ValidationError) as exc:  # pragma: no cover
        logging.error("Failed to create rule: %s", exc)
        raise HTTPException(status_code=400, detail=str(exc))


@app.delete("/rules/{rule_id}", status_code=204)
async def delete_rule(rule_id: int):
    """Delete an existing rule by id."""
    pool = app.state.db_pool
    if pool is None:
        raise HTTPException(status_code=500, detail="Database pool not initialized")
    async with pool.acquire() as connection:
        result = await connection.execute("DELETE FROM rules WHERE id = $1", rule_id)
    if result == "DELETE 0":
        raise HTTPException(status_code=404, detail="Rule not found")


@app.get("/alerts", response_model=list[AlertRecord])
async def get_alerts(limit: int = 50):
    """Return recent alerts, newest first."""
    pool = app.state.db_pool
    if pool is None:
        raise HTTPException(status_code=500, detail="Database pool not initialized")
    limit_value = max(1, min(limit, 200))
    async with pool.acquire() as connection:
        rows = await connection.fetch(
            "SELECT id, rule_id, symbol, condition, threshold, triggered_price, triggered_at FROM alerts ORDER BY triggered_at DESC LIMIT $1",
            limit_value,
        )
        return [AlertRecord(**dict(row)) for row in rows]


@app.get("/metrics", response_model=MetricsResponse)
async def get_metrics():
    """Return runtime metrics for ticks, alerts, and latency."""
    redis_client = app.state.redis_client
    if redis_client is None:
        raise HTTPException(status_code=500, detail="Redis client not initialized")
    ticks_value = 0
    alerts_value = 0
    p99_value = 0.0
    try:
        ticks = await redis_client.get(METRIC_TICKS_KEY)
        alerts = await redis_client.get(METRIC_ALERTS_KEY)
        p99 = await redis_client.get(METRIC_P99_KEY)
        ticks_value = int(ticks) if ticks and ticks.isdigit() else 0
        alerts_value = int(alerts) if alerts and alerts.isdigit() else 0
        p99_value = float(p99) if p99 else 0.0
    except Exception as exc:  # pragma: no cover
        logging.error("Failed to read metrics from Redis: %s", exc)
    return MetricsResponse(
        ticks_processed=ticks_value,
        alerts_fired=alerts_value,
        p99_ms=p99_value,
        uptime_seconds=time.time() - app.state.start_time,
    )


@app.get("/", response_class=HTMLResponse)
async def homepage():
    """Serve the frontend page from disk if requested."""
    try:
        with open(os.path.join(os.path.dirname(__file__), "..", "frontend", "index.html"), "r", encoding="utf-8") as html_file:
            return HTMLResponse(html_file.read())
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Frontend page not found")


@app.websocket("/ws/alerts")
async def websocket_alerts(websocket: WebSocket):
    """Provide a websocket endpoint for browser alert streaming."""
    await websocket.accept()
    app.state.websockets.add(websocket)
    logging.info("Websocket connected: %s", websocket.client)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        logging.info("Websocket disconnected: %s", websocket.client)
    finally:
        app.state.websockets.discard(websocket)
