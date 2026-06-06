import os
from typing import Optional

import asyncpg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://user:pass@localhost/alertengine")


async def create_pool() -> asyncpg.Pool:
    """Create an asyncpg connection pool for PostgreSQL."""
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL must be set in environment")
    return await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)


async def close_pool(pool: Optional[asyncpg.Pool]) -> None:
    """Close the asyncpg connection pool if it exists."""
    if pool is not None:
        await pool.close()
