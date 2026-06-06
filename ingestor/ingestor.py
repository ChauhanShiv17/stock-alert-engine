import asyncio
import json
import logging
import os
from datetime import datetime

import redis.asyncio as aioredis
import websockets
from dotenv import load_dotenv

SYMBOLS = ["AAPL", "GOOGL", "TSLA", "MSFT", "AMZN"]
LOG_EVERY = 100
BACKOFF_BASE = 1
BACKOFF_MAX = 30

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

load_dotenv()
FINNHUB_TOKEN = os.getenv("FINNHUB_TOKEN")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")


async def publish_tick(redis_client: aioredis.Redis, tick: dict) -> None:
    """Publish a normalized tick payload to Redis."""
    try:
        await redis_client.publish("ticks", json.dumps(tick))
    except Exception as exc:  # pragma: no cover
        logging.error("Failed to publish tick to Redis: %s", exc)


async def subscribe_symbols(websocket):
    """Subscribe to configured symbols on the Finnhub websocket."""
    for symbol in SYMBOLS:
        await websocket.send(json.dumps({"type": "subscribe", "symbol": symbol}))
        logging.info("Subscribed to symbol: %s", symbol)


async def handle_message(redis_client: aioredis.Redis, message: str, counter: int) -> int:
    """Process a single Finnhub message and publish trade ticks."""
    try:
        payload = json.loads(message)
    except json.JSONDecodeError as exc:
        logging.error("Malformed JSON from Finnhub: %s", exc)
        return counter

    if payload.get("type") != "trade" or "data" not in payload:
        return counter

    for trade in payload["data"]:
        tick = {
            "s": trade.get("s"),
            "p": float(trade.get("p", 0.0)),
            "v": int(trade.get("v", 0)),
            "t": int(trade.get("t", 0)),
        }
        await publish_tick(redis_client, tick)
        counter += 1
        if counter % LOG_EVERY == 0:
            log_time = datetime.utcfromtimestamp(tick["t"] / 1000 if tick["t"] > 1e10 else tick["t"]) if tick["t"] else datetime.utcnow()
            logging.info(
                "Tick %d: %s price=%.2f volume=%d time=%s",
                counter,
                tick["s"],
                tick["p"],
                tick["v"],
                log_time.isoformat(),
            )
    return counter


async def connect_and_run() -> None:
    """Connect to Finnhub websocket and forward ticks to Redis."""
    if not FINNHUB_TOKEN:
        raise RuntimeError("FINNHUB_TOKEN is required in environment")

    redis_client = aioredis.from_url(REDIS_URL, encoding="utf-8", decode_responses=True)
    counter = 0
    backoff = BACKOFF_BASE

    try:
        while True:
            ws_url = f"wss://ws.finnhub.io?token={FINNHUB_TOKEN}"
            try:
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=10) as websocket:
                    logging.info("Connected to Finnhub websocket")
                    await subscribe_symbols(websocket)
                    while True:
                        message = await websocket.recv()
                        counter = await handle_message(redis_client, message, counter)
                        backoff = BACKOFF_BASE
            except (websockets.WebSocketException, ConnectionError, asyncio.TimeoutError) as exc:
                logging.warning("Finnhub connection lost: %s", exc)
            except Exception as exc:  # pragma: no cover
                logging.exception("Unexpected error during websocket processing: %s", exc)

            logging.info("Reconnecting in %ss", backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, BACKOFF_MAX)
    finally:
        await redis_client.close()
        logging.info("Redis client closed")


if __name__ == "__main__":
    asyncio.run(connect_and_run())
