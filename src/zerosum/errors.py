"""Domain errors, rendered as RFC 9457 problem details by the API layer."""

from typing import Any


class LedgerError(Exception):
    status: int = 400
    code: str = "ledger_error"
    title: str = "Ledger error"
    headers: dict[str, str] = {}  # noqa: RUF012 - class-level constant, never mutated

    def __init__(self, detail: str, **extra: Any) -> None:
        super().__init__(detail)
        self.detail = detail
        self.extra = extra

    def to_problem(self) -> dict[str, Any]:
        return {
            "type": f"/errors/{self.code.replace('_', '-')}",
            "title": self.title,
            "status": self.status,
            "code": self.code,
            "detail": self.detail,
            **self.extra,
        }


class NotFound(LedgerError):
    status, code, title = 404, "not_found", "Resource not found"


class InsufficientFunds(LedgerError):
    status, code, title = 422, "insufficient_funds", "Insufficient funds"


class CurrencyMismatch(LedgerError):
    status, code, title = 422, "currency_mismatch", "Currency mismatch"


class UnbalancedTransaction(LedgerError):
    status, code, title = 422, "unbalanced_transaction", "Transaction does not balance"


class IdempotencyKeyMissing(LedgerError):
    status, code, title = 400, "idempotency_key_missing", "Idempotency-Key header required"


class IdempotencyKeyReused(LedgerError):
    status, code, title = 422, "idempotency_key_reused", "Idempotency key reused"


class AlreadyReversed(LedgerError):
    status, code, title = 409, "already_reversed", "Transaction already reversed"


class Unauthorized(LedgerError):
    status, code, title = 401, "unauthorized", "Authentication required"
    headers = {"WWW-Authenticate": 'Bearer realm="zerosum"'}  # noqa: RUF012


class Forbidden(LedgerError):
    status, code, title = 403, "forbidden", "Not allowed"


# Timeouts. In every case the database transaction was rolled back, so nothing was written
# and retrying with the same Idempotency-Key is safe. 503 + Retry-After tells clients so.
class _RetryableTimeout(LedgerError):
    status = 503
    headers = {"Retry-After": "1"}  # noqa: RUF012


class LockTimeout(_RetryableTimeout):
    code, title = "lock_timeout", "Timed out waiting for a lock on a busy account"


class StatementTimeout(_RetryableTimeout):
    code, title = "statement_timeout", "Database statement timed out"


class PoolTimeout(_RetryableTimeout):
    code, title = "pool_timeout", "Timed out waiting for a database connection"


class HoldNotPending(LedgerError):
    status, code, title = 409, "hold_not_pending", "Hold is no longer pending"


class HoldExpired(LedgerError):
    status, code, title = 409, "hold_expired", "Hold has expired"


class InvalidWebhookUrl(LedgerError):
    status, code, title = 422, "invalid_webhook_url", "Webhook URL not allowed"


class DeliveryNotRetryable(LedgerError):
    status, code, title = 409, "delivery_not_retryable", "Delivery can't be retried"


class ExceedsHold(LedgerError):
    status, code, title = 422, "exceeds_hold", "Amount exceeds the held amount"


class RateLimited(LedgerError):
    status, code, title = 429, "rate_limited", "Too many requests"

    def __init__(self, detail: str, *, retry_after: int) -> None:
        super().__init__(detail, retry_after=retry_after)
        self.headers = {"Retry-After": str(retry_after)}
