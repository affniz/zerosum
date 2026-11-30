import json
from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

# 10^12 minor units (e.g. $10bn). Keeps every amount far inside bigint and JS-safe integers.
MAX_AMOUNT = 1_000_000_000_000

Currency = Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")]
# strict: reject 10.5, "10" and 10.0. Money amounts must be integers of minor units.
Amount = Annotated[int, Field(strict=True, gt=0, le=MAX_AMOUNT)]
Direction = Literal["debit", "credit"]
Description = Annotated[str, StringConstraints(min_length=1, max_length=500)]


class _Input(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _WithMetadata(_Input):
    description: Description | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("metadata")
    @classmethod
    def _limit_metadata(cls, value: dict[str, Any]) -> dict[str, Any]:
        if len(json.dumps(value)) > 4096:
            raise ValueError("metadata must serialize to at most 4096 bytes")
        return value


# --- requests ----------------------------------------------------------------------------
class AccountCreate(_Input):
    name: Annotated[str, StringConstraints(min_length=1, max_length=200)]
    currency: Currency
    normal_balance: Direction = Field(
        description="'credit' for liabilities such as customer wallets, 'debit' for assets."
    )
    allow_overdraft: bool = False


class TransferCreate(_WithMetadata):
    debit_account_id: UUID
    credit_account_id: UUID
    amount: Amount
    currency: Currency

    @model_validator(mode="after")
    def _distinct_accounts(self) -> "TransferCreate":
        if self.debit_account_id == self.credit_account_id:
            raise ValueError("debit_account_id and credit_account_id must differ")
        return self


class EntryCreate(_Input):
    account_id: UUID
    direction: Direction
    amount: Amount


class TransactionCreate(_WithMetadata):
    currency: Currency
    entries: list[EntryCreate] = Field(min_length=2, max_length=100)


class ReversalCreate(_Input):
    description: Description | None = None


MAX_HOLD_SECONDS = 30 * 24 * 3600


class HoldCreate(_WithMetadata):
    debit_account_id: UUID
    credit_account_id: UUID
    amount: Amount
    currency: Currency
    expires_in_seconds: Annotated[int, Field(strict=True, ge=1, le=MAX_HOLD_SECONDS)] = (
        7 * 24 * 3600
    )

    @model_validator(mode="after")
    def _distinct_accounts(self) -> "HoldCreate":
        if self.debit_account_id == self.credit_account_id:
            raise ValueError("debit_account_id and credit_account_id must differ")
        return self


class HoldPost(_Input):
    amount: Amount | None = Field(
        default=None, description="Amount to capture. Defaults to the full hold."
    )


class RaceCreate(_Input):
    debit_account_id: UUID
    credit_account_id: UUID
    amount: Amount = Field(description="Each attempt transfers this much.")
    attempts: Annotated[int, Field(strict=True, ge=2, le=100)] = 50

    @model_validator(mode="after")
    def _distinct_accounts(self) -> "RaceCreate":
        if self.debit_account_id == self.credit_account_id:
            raise ValueError("debit_account_id and credit_account_id must differ")
        return self


EventType = Literal[
    "transaction.posted", "hold.created", "hold.posted", "hold.voided", "hold.expired"
]


class WebhookEndpointCreate(_Input):
    url: Annotated[str, StringConstraints(min_length=1, max_length=2048)]
    event_types: list[EventType] = Field(
        default_factory=list, max_length=10, description="Empty subscribes to every type."
    )
    description: Description | None = None


class SinkFail(_Input):
    count: Annotated[int, Field(strict=True, ge=0, le=10)] = 2


class TenantCreate(_Input):
    name: Annotated[str, StringConstraints(min_length=1, max_length=200)]


class ApiKeyCreate(_Input):
    name: Annotated[str, StringConstraints(min_length=1, max_length=200)] | None = None


# --- responses ---------------------------------------------------------------------------
class Account(BaseModel):
    id: UUID
    name: str
    currency: str
    normal_balance: Direction
    allow_overdraft: bool
    balance: int
    available: int = Field(description="Balance minus pending outflows: what can be spent now.")
    debits_posted: int
    credits_posted: int
    debits_pending: int
    credits_pending: int
    created_at: datetime


class AccountPage(BaseModel):
    data: list[Account]
    next_cursor: str | None


class Entry(BaseModel):
    id: int
    account_id: UUID
    direction: Direction
    amount: int
    currency: str


class Transaction(BaseModel):
    id: UUID
    description: str | None
    metadata: dict[str, Any]
    reverses_transaction_id: UUID | None
    created_at: datetime
    entries: list[Entry]


class AccountEntry(BaseModel):
    id: int
    transaction_id: UUID
    direction: Direction
    amount: int
    currency: str
    description: str | None
    created_at: datetime


class EntryPage(BaseModel):
    data: list[AccountEntry]
    next_cursor: str | None


class Balance(BaseModel):
    account_id: UUID
    currency: str
    balance: int
    as_of: datetime


class AccountMismatch(BaseModel):
    account_id: UUID
    debits_posted: int
    credits_posted: int
    entry_debits: int
    entry_credits: int


class UnbalancedGroup(BaseModel):
    transaction_id: UUID
    currency: str
    debits: int
    credits: int


class PendingMismatch(BaseModel):
    account_id: UUID
    debits_pending: int
    credits_pending: int
    hold_debits: int
    hold_credits: int


class ReconciliationReport(BaseModel):
    ok: bool
    checked_at: datetime
    accounts_checked: int
    entries_checked: int
    account_mismatches: list[AccountMismatch]
    unbalanced_transactions: list[UnbalancedGroup]
    pending_mismatches: list[PendingMismatch]


class Tenant(BaseModel):
    id: UUID
    name: str
    created_at: datetime


class ApiKeyCreated(BaseModel):
    id: UUID
    tenant_id: UUID
    name: str | None
    prefix: str
    created_at: datetime
    key: str = Field(description="The full API key. Shown only once; store it now.")


class TenantCreated(BaseModel):
    tenant: Tenant
    api_key: ApiKeyCreated


class Hold(BaseModel):
    id: UUID
    debit_account_id: UUID
    credit_account_id: UUID
    currency: str
    amount: int
    status: Literal["pending", "posted", "voided", "expired"]
    expires_at: datetime
    posted_amount: int | None
    posted_transaction_id: UUID | None
    description: str | None
    metadata: dict[str, Any]
    created_at: datetime
    resolved_at: datetime | None


class RaceAttempt(BaseModel):
    attempt: int
    outcome: Literal["posted", "rejected"]
    code: str | None = Field(description="Why a rejected attempt was rejected.")
    transaction_id: UUID | None
    started_ms: float = Field(description="When it got a connection, after the gate opened.")
    finished_ms: float


class RaceAudit(BaseModel):
    ok: bool
    accounts_checked: int
    mismatches: list[AccountMismatch]


class RaceResult(BaseModel):
    attempts: int
    posted: int
    rejected: dict[str, int]
    concurrency: int = Field(description="Attempts allowed in the database at once.")
    peak_in_flight: int
    elapsed_ms: float
    results: list[RaceAttempt]
    before: list[Account]
    after: list[Account]
    audit: RaceAudit


class WebhookEndpoint(BaseModel):
    id: UUID
    url: str
    event_types: list[str]
    description: str | None
    created_at: datetime
    disabled_at: datetime | None


class WebhookEndpointCreated(WebhookEndpoint):
    secret: str = Field(
        description="Signing secret for Zerosum-Signature. Shown only once; store it now."
    )


class WebhookDelivery(BaseModel):
    id: UUID
    endpoint_id: UUID
    event_id: UUID
    event_type: str
    status: Literal["pending", "delivered", "failed"]
    attempts: int
    next_attempt_at: datetime
    last_attempt_at: datetime | None
    last_status_code: int | None
    last_error: str | None
    delivered_at: datetime | None
    created_at: datetime


class DeliveryPage(BaseModel):
    data: list[WebhookDelivery]
    next_cursor: str | None


class Event(BaseModel):
    id: UUID
    type: str
    data: dict[str, Any]
    created_at: datetime


class EventPage(BaseModel):
    data: list[Event]
    next_cursor: str | None


class Sink(BaseModel):
    token: str
    url: str
    fail_next: int


class SinkRequest(BaseModel):
    id: int
    headers: dict[str, str]
    body: str
    responded_with: int
    received_at: datetime
