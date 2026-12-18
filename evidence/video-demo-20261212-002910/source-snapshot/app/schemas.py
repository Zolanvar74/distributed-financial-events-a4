from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class FinancialEvent(BaseModel):
    # Canonical event schema shared by the API producer and consumers.
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=8, max_length=128)
    account_id: str = Field(min_length=1, max_length=64)
    event_type: Literal["DEPOSIT", "WITHDRAWAL", "TRANSFER", "STATUS_CHANGE"]
    amount: Decimal = Field(ge=0, max_digits=20, decimal_places=2)
    currency: str = Field(default="IRR", min_length=3, max_length=3)
    event_timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("currency")
    @classmethod
    def normalize_currency(cls, value: str) -> str:
        value = value.upper()
        if len(value) != 3 or not value.isalpha():
            raise ValueError("currency must be a three-letter code")
        return value

    @field_validator("event_timestamp")
    @classmethod
    def ensure_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value
