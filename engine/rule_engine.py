import asyncio
import json
import logging
import os
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

import asyncpg
import redis.asyncio as aioredis
from dotenv import load_dotenv

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

load_dotenv()
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://user:pass@localhost/alertengine")
RULE_RELOAD_SECONDS = 30
COOLDOWN_SECONDS = 60
METRIC_TICKS_KEY = "metrics:ticks_processed"
METRIC_ALERTS_KEY = "metrics:alerts_fired"
METRIC_P99_KEY = "metrics:p99_ms"


@dataclass
class Rule:
    id: int
    symbol: str
    condition: str
    threshold: float


def calculate_p99(latencies: list[float]) -> float:
    """Calculate the P99 latency from a list of latencies in seconds."""
    if not latencies:
        return 0.0
    sorted_latencies = sorted(latencies)
    index = min(len(sorted_latencies) - 1, int(len(sorted_latencies) * 0.99))
    return sorted_latencies[index] * 1000.0


async def load_rules(pool: asyncpg.Pool) -> dict[str, list[Rule]]:
    """Load active rules from PostgreSQL and organize them by symbol."""
    query = "SELECT id, symbol, condition, threshold FROM rules WHERE active = TRUE"
    rules_by_symbol: dict[str, list[Rule]] = defaultdict(list)
    try:
        async with pool.acquire() as connection:
            rows = await connection.fetch(query)
            for row in rows:
                rule = Rule(
                    id=row["id"],
                    symbol=row["symbol"],
                    condition=row["condition"],
                    threshold=row["threshold"],
                )
                rules_by_symbol[rule.symbol].append(rule)
        logging.info("Loaded %d active rules from database", sum(len(v) for v in rules_by_symbol.values()))
    except Exception as exc:  # pragma: no cover
        logging.exception("Failed to load rules from database: %s", exc)
    return rules_by_symbol


def should_fire(rule: Rule, tick: dict[str, Any]) -> bool:
    """Evaluate whether a rule should fire for a given tick."""
    price = tick["p"]
    volume = tick["v"]

    if rule.condition == "price_above":
        return price > rule.threshold
    if rule.condition == "price_below":
        return price < rule.threshold
    if rule.condition == "volume_spike":
        return volume > rule.threshold
    return False


async def insert_alert(connection: asyncpg.Connection, rule: Rule, tick: dict[str, Any]) -> None:
    """Insert a fired alert into the alerts table."""
    await connection.execute(
        """
        INSERT INTO alerts (rule_id, symbol, condition, threshold, triggered_price)
        VALUES ($1, $2, $3, $4, $5)
        """,
        rule.id,
        rule.symbol,
        rule.condition,
        rule.threshold,
        tick["p"],
    )


async def publish_alert(redis_client: aioredis.Redis, rule: Rule, tick: dict[str, Any]) -> None:
    """Publish a fired alert record to Redis."""
    payload = {
        "rule_id": rule.id,
        "symbol": rule.symbol,
        "condition": rule.condition,
        "threshold": rule.threshold,
        "price": tick["p"],
        "fired_at": int(time.time() * 1000),
    }
    try:
        await redis_client.publish("alerts", json.dumps(payload))
    except Exception as exc:  # pragma: no cover
        logging.error("Failed to publish alert to Redis: %s", exc)


async def process_tick(
    tick: dict[str, Any],
    rules_by_symbol: dict[str, list[Rule]],
    cooldowns: dict[int, float],
    pool: asyncpg.Pool,
    redis_client: aioredis.Redis,
) -> bool:
    """Evaluate rules for a tick and fire any matching alerts."""
    symbol = tick.get("s")
    if not symbol or symbol not in rules_by_symbol:
        return False

    fired_any = False
    now = time.time()
    for rule in rules_by_symbol[symbol]:
        last_fired = cooldowns.get(rule.id, 0.0)
        if now - last_fired < COOLDOWN_SECONDS:
            continue
        if should_fire(rule, tick):
            try:
                async with pool.acquire() as connection:
                    await insert_alert(connection, rule, tick)
                await publish_alert(redis_client, rule, tick)
                await redis_client.incr(METRIC_ALERTS_KEY)
                cooldowns[rule.id] = now
                fired_any = True
                logging.info(
                    "Rule %d fired for %s: %s %.2f at %.2f",
                    rule.id,
                    symbol,
                    rule.condition,
                    rule.threshold,
                    tick["p"],
                )
            except Exception as exc:  # pragma: no cover
                logging.exception("Failed to process alert for rule %d: %s", rule.id, exc)
    return fired_any


async def event_loop(pool: asyncpg.Pool, redis_client: aioredis.Redis) -> None:
    """Main event loop that consumes ticks, evaluates rules, and tracks metrics."""
    rules_by_symbol = await load_rules(pool)
    cooldowns: dict[int, float] = {}
    last_reload = time.time()
    latency_samples: list[float] = []
    tick_count = 0

    pubsub = redis_client.pubsub()
    await pubsub.subscribe("ticks")
    logging.info("Subscribed to Redis ticks channel")

    try:
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message is None:
                if time.time() - last_reload > RULE_RELOAD_SECONDS:
                    rules_by_symbol = await load_rules(pool)
                    last_reload = time.time()
                continue

            data = message.get("data")
            if not isinstance(data, str):
                continue
            try:
                tick = json.loads(data)
            except json.JSONDecodeError as exc:
                logging.error("Malformed tick payload from Redis: %s", exc)
                continue

            start = time.perf_counter()
            await process_tick(tick, rules_by_symbol, cooldowns, pool, redis_client)
            latency = time.perf_counter() - start
            latency_samples.append(latency)
            tick_count += 1
            await redis_client.incr(METRIC_TICKS_KEY)

            if tick_count % 500 == 0:
                p99_ms = calculate_p99(latency_samples)
                await redis_client.set(METRIC_P99_KEY, f"{p99_ms:.2f}")
                logging.info("Processed %d ticks, P99 latency %.2f ms", tick_count, p99_ms)
                latency_samples.clear()

            if time.time() - last_reload > RULE_RELOAD_SECONDS:
                rules_by_symbol = await load_rules(pool)
                last_reload = time.time()
    finally:
        await pubsub.unsubscribe("ticks")
        await pubsub.close()
        logging.info("Redis pubsub closed")


async def main() -> None:
    """Run the rule engine with Redis and PostgreSQL connections."""
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is required in environment")
    redis_client = aioredis.from_url(REDIS_URL, encoding="utf-8", decode_responses=True)
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    try:
        await event_loop(pool, redis_client)
    finally:
        await pool.close()
        await redis_client.close()
        logging.info("Rule engine shutdown complete")


if __name__ == "__main__":
    asyncio.run(main())
