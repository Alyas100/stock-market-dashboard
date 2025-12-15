# common/schemas.py
import uuid
from pydantic import BaseModel, Field
from typing import Optional, List, Dict
from datetime import datetime
from enum import Enum

class StockSource(str, Enum):
    YAHOO = "yahoo"
    ALPHA_VANTAGE = "alpha_vantage"
    SIMULATED = "simulated"

class StockData(BaseModel):
    symbol: str = Field(..., description="Stock symbol (e.g., AAPL)")
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    open: float
    high: float
    low: float
    close: float
    volume: int
    source: StockSource
    raw_data: Optional[Dict] = None

class TechnicalIndicators(BaseModel):
    symbol: str
    timestamp: datetime
    sma_20: Optional[float] = None
    sma_50: Optional[float] = None
    ema_12: Optional[float] = None
    ema_26: Optional[float] = None
    macd: Optional[float] = None
    macd_signal: Optional[float] = None
    rsi: Optional[float] = None
    bollinger_upper: Optional[float] = None
    bollinger_lower: Optional[float] = None
    atr: Optional[float] = None
    volatility: Optional[float] = None

class AlertType(str, Enum):
    PRICE_THRESHOLD = "price_threshold"
    VOLUME_SPIKE = "volume_spike"
    TECHNICAL_SIGNAL = "technical_signal"
    PATTERN_RECOGNITION = "pattern_recognition"

class Alert(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    symbol: str
    timestamp: datetime
    alert_type: AlertType
    message: str
    priority: str = "medium"  # low, medium, high, critical
    data: Dict
    acknowledged: bool = False