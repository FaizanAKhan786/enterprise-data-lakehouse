"""Explicit source schema contracts and ingestion metadata definitions."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Annotated, Any

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

TWO_PLACES = Decimal("0.01")
FOUR_PLACES = Decimal("0.0001")


def _parse_utc_datetime(value: Any) -> datetime:
    """Parse ISO strings or datetimes into timezone-aware UTC datetimes."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Empty timestamp string")
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        dt = datetime.fromisoformat(cleaned)
    else:
        raise ValueError(f"Expected datetime or ISO string, got {type(value).__name__}")

    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _parse_nullable_utc_datetime(value: Any) -> datetime | None:
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    return _parse_utc_datetime(value)


def _parse_currency(value: Any) -> Decimal:
    if isinstance(value, bool):
        raise ValueError("Boolean is not a valid currency amount")
    dec = Decimal(str(value).strip())
    if dec < Decimal("0.00"):
        raise ValueError(f"Currency value must be non-negative, got {dec}")
    return dec.quantize(TWO_PLACES, rounding=ROUND_HALF_UP)


def _parse_rate(value: Any) -> Decimal:
    dec = Decimal(str(value).strip())
    if dec <= Decimal("0"):
        raise ValueError(f"Exchange rate must be positive, got {dec}")
    return dec.quantize(FOUR_PLACES, rounding=ROUND_HALF_UP)


def _parse_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "1", "yes", "t"}:
            return True
        if lowered in {"false", "0", "no", "f"}:
            return False
    raise ValueError(f"Invalid boolean value: {value!r}")


def _empty_to_none(value: Any) -> Any:
    if isinstance(value, str) and not value.strip():
        return None
    return value


UtcDatetime = Annotated[datetime, BeforeValidator(_parse_utc_datetime)]
NullableUtcDatetime = Annotated[datetime | None, BeforeValidator(_parse_nullable_utc_datetime)]
Money = Annotated[Decimal, BeforeValidator(_parse_currency)]
RateDecimal = Annotated[Decimal, BeforeValidator(_parse_rate)]
StrictBool = Annotated[bool, BeforeValidator(_parse_bool)]
OptionalStr = Annotated[str | None, BeforeValidator(_empty_to_none)]


class ContractBase(BaseModel):
    """Base contract enforcing trimmed strings and no unexpected silent coercions."""

    model_config = ConfigDict(str_strip_whitespace=True, extra="ignore")


class CustomerRecord(ContractBase):
    customer_id: str = Field(min_length=1, max_length=64)
    email: str = Field(min_length=3, max_length=255)
    first_name: str = Field(min_length=1, max_length=100)
    last_name: str = Field(min_length=1, max_length=100)
    country: str = Field(min_length=2, max_length=100)
    city: str = Field(min_length=1, max_length=100)
    segment: str = Field(min_length=1, max_length=50)
    signup_date: date
    is_active: StrictBool
    created_at: UtcDatetime
    updated_at: UtcDatetime

    @field_validator("email")
    @classmethod
    def validate_email_shape(cls, value: str) -> str:
        if "@" not in value:
            raise ValueError(f"Invalid email address: {value!r}")
        return value.lower()


class ProductRecord(ContractBase):
    product_id: str = Field(min_length=1, max_length=64)
    sku: str = Field(min_length=1, max_length=64)
    product_name: str = Field(min_length=1, max_length=255)
    category: str = Field(min_length=1, max_length=100)
    subcategory: str = Field(min_length=1, max_length=100)
    brand: str = Field(min_length=1, max_length=100)
    unit_price: Money
    cost_price: Money
    currency: str = Field(min_length=3, max_length=3)
    is_active: StrictBool
    created_at: UtcDatetime
    updated_at: UtcDatetime

    @field_validator("currency")
    @classmethod
    def uppercase_currency(cls, value: str) -> str:
        return value.upper()


class OrderRecord(ContractBase):
    order_id: str = Field(min_length=1, max_length=64)
    customer_id: str = Field(min_length=1, max_length=64)
    order_status: str = Field(min_length=1, max_length=32)
    order_channel: str = Field(min_length=1, max_length=32)
    currency: str = Field(min_length=3, max_length=3)
    subtotal_amount: Money
    discount_amount: Money
    tax_amount: Money
    total_amount: Money
    shipping_country: str = Field(min_length=2, max_length=100)
    order_timestamp: UtcDatetime
    updated_at: UtcDatetime

    @field_validator("currency")
    @classmethod
    def uppercase_currency(cls, value: str) -> str:
        return value.upper()

    @model_validator(mode="after")
    def verify_order_totals(self) -> OrderRecord:
        expected = self.subtotal_amount - self.discount_amount + self.tax_amount
        if abs(expected - self.total_amount) > Decimal("0.02"):
            raise ValueError(
                f"Order total mismatch for {self.order_id}: "
                f"expected {expected}, got {self.total_amount}"
            )
        return self


class OrderItemRecord(ContractBase):
    order_item_id: str = Field(min_length=1, max_length=64)
    order_id: str = Field(min_length=1, max_length=64)
    product_id: str = Field(min_length=1, max_length=64)
    quantity: int = Field(gt=0)
    unit_price: Money
    discount_amount: Money
    line_total: Money
    created_at: UtcDatetime
    updated_at: UtcDatetime


class PaymentRecord(ContractBase):
    payment_id: str = Field(min_length=1, max_length=64)
    order_id: str = Field(min_length=1, max_length=64)
    payment_method: str = Field(min_length=1, max_length=32)
    payment_status: str = Field(min_length=1, max_length=32)
    amount: Money
    currency: str = Field(min_length=3, max_length=3)
    transaction_ref: str = Field(min_length=1, max_length=128)
    paid_at: NullableUtcDatetime = None
    updated_at: UtcDatetime

    @field_validator("currency")
    @classmethod
    def uppercase_currency(cls, value: str) -> str:
        return value.upper()


class EventRecord(ContractBase):
    event_id: str = Field(min_length=1, max_length=64)
    customer_id: OptionalStr = None
    session_id: str = Field(min_length=1, max_length=64)
    event_type: str = Field(min_length=1, max_length=64)
    product_id: OptionalStr = None
    page_url: str = Field(min_length=1, max_length=512)
    device_type: str = Field(min_length=1, max_length=32)
    event_timestamp: UtcDatetime


class FxRateRecord(ContractBase):
    rate_id: str = Field(min_length=1, max_length=64)
    base_currency: str = Field(min_length=3, max_length=3)
    target_currency: str = Field(min_length=3, max_length=3)
    rate: RateDecimal
    rate_date: date
    fetched_at: UtcDatetime


@dataclass(frozen=True)
class EntitySpec:
    """Metadata describing an ingestible entity's contract and watermark keys."""

    name: str
    model: type[ContractBase]
    primary_key: str
    watermark_column: str
    default_filename: str
    default_format: str


ENTITY_SPECS: dict[str, EntitySpec] = {
    "customers": EntitySpec(
        name="customers",
        model=CustomerRecord,
        primary_key="customer_id",
        watermark_column="updated_at",
        default_filename="customers.csv",
        default_format="csv",
    ),
    "products": EntitySpec(
        name="products",
        model=ProductRecord,
        primary_key="product_id",
        watermark_column="updated_at",
        default_filename="products.csv",
        default_format="csv",
    ),
    "orders": EntitySpec(
        name="orders",
        model=OrderRecord,
        primary_key="order_id",
        watermark_column="updated_at",
        default_filename="orders.csv",
        default_format="csv",
    ),
    "order_items": EntitySpec(
        name="order_items",
        model=OrderItemRecord,
        primary_key="order_item_id",
        watermark_column="updated_at",
        default_filename="order_items.csv",
        default_format="csv",
    ),
    "payments": EntitySpec(
        name="payments",
        model=PaymentRecord,
        primary_key="payment_id",
        watermark_column="updated_at",
        default_filename="payments.jsonl",
        default_format="jsonl",
    ),
    "events": EntitySpec(
        name="events",
        model=EventRecord,
        primary_key="event_id",
        watermark_column="event_timestamp",
        default_filename="events.jsonl",
        default_format="jsonl",
    ),
    "fx_rates": EntitySpec(
        name="fx_rates",
        model=FxRateRecord,
        primary_key="rate_id",
        watermark_column="fetched_at",
        default_filename="fx_rates.jsonl",
        default_format="api",
    ),
}

CORE_ENTITIES: tuple[str, ...] = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "events",
)


@dataclass
class EntityIngestionResult:
    """Execution telemetry for a single entity ingestion run."""

    entity_name: str
    source_type: str
    run_id: str
    records_read: int
    records_valid: int
    records_invalid: int
    records_new_or_updated: int
    duplicates_skipped: int
    total_landing_records: int
    watermark_before: str | None
    watermark_after: str | None
    landing_path: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
