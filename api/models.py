from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, Field


class RuleCreate(BaseModel):
    symbol: str = Field(..., min_length=1, max_length=16)
    condition: Literal["price_above", "price_below", "volume_spike"]
    threshold: float


class RuleRecord(BaseModel):
    id: int
    symbol: str
    condition: str
    threshold: float
    active: bool
    created_at: datetime


class AlertRecord(BaseModel):
    id: int
    rule_id: Optional[int]
    symbol: str
    condition: str
    threshold: float
    triggered_price: float
    triggered_at: datetime


class MetricsResponse(BaseModel):
    ticks_processed: int
    alerts_fired: int
    p99_ms: float
    uptime_seconds: float
