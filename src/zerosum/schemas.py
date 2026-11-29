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
    debits_posted: int
    credits_posted: int
    created_at: datetime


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


class ReconciliationReport(BaseModel):
    ok: bool
    checked_at: datetime
    accounts_checked: int
    entries_checked: int
    account_mismatches: list[AccountMismatch]
    unbalanced_transactions: list[UnbalancedGroup]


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
