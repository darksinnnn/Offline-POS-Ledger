"""Application exception hierarchy."""


class LedgerError(Exception):
    """Base exception for Offline POS Ledger errors."""


class ClockConfigurationError(LedgerError):
    """Raised when simulation clock configuration or DB state is invalid."""


class ClockMonotonicityError(LedgerError):
    """Raised when attempting to move the simulation clock backwards."""


class EventIdReuseError(LedgerError):
    """Raised with HTTP 409 when an event_id is reused with a different canonical payload."""


class UnknownStoreError(LedgerError):
    """Raised when an event references an unknown or disabled store."""


class BatchTooLargeError(LedgerError):
    """Raised when a batch exceeds configured batch_max_size."""


class RetryExhaustedError(LedgerError):
    """Raised with HTTP 503 when retryable 40P01/40001 transaction errors exhaust retries."""


class DayCloseTooEarlyError(LedgerError):
    """Raised with HTTP 409 when closing a business day before its scheduled 02:00 cutoff outside simulation mode."""


class IdempotencyKeyConflictError(LedgerError):
    """Raised with HTTP 409 when an Idempotency-Key is reused with a different request payload."""


class CardNotFoundError(LedgerError):
    """Raised with HTTP 404 when a referenced gift card does not exist."""


class LeaseNotFoundError(LedgerError):
    """Raised with HTTP 404 when a referenced gift-card lease does not exist."""


class GiftCardConflictError(LedgerError):
    """Raised with HTTP 409 for gift-card business conflicts (insufficient spendable, cap exceeded, live lease)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class GiftCardValidationError(LedgerError):
    """Raised with HTTP 422 for gift-card policy/expiry validation errors."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class AccountNotFoundError(LedgerError):
    """Raised with HTTP 404 when a referenced loyalty account does not exist."""


class LoyaltyConflictError(LedgerError):
    """Raised with HTTP 409 for loyalty conflicts (duplicate opening balance, negative/insufficient balance)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class LoyaltyValidationError(LedgerError):
    """Raised with HTTP 422 for loyalty payload validation errors."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class RebuildInvariantError(LedgerError):
    """Raised when shadow projection rebuild fails independent domain invariant validation."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
