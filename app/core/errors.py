"""Application exception hierarchy."""


class LedgerError(Exception):
    """Base exception for Offline POS Ledger errors."""


class ClockConfigurationError(LedgerError):
    """Raised when simulation clock configuration or DB state is invalid."""


class ClockMonotonicityError(LedgerError):
    """Raised when attempting to move the simulation clock backwards."""
