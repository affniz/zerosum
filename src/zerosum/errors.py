"""Domain errors, rendered as RFC 9457 problem details by the API layer."""

from typing import Any


class LedgerError(Exception):
    status: int = 400
    code: str = "ledger_error"
    title: str = "Ledger error"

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
