"""Stable, deliberately redacted SDK exceptions."""
class SpotliteError(Exception):
    """Base class for safe-to-display SDK failures."""


class ConfigurationError(SpotliteError):
    pass


class APIError(SpotliteError):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class OrderRejected(APIError):
    """A definitive rejection containing only known validation field names."""

    def __init__(self, status, fields=()):
        detail = "Check provider fields " + ", ".join(fields) + "." if fields else "Review access and order parameters."
        super().__init__(f"Order request rejected (HTTP {status}). {detail}", status)


class TransportError(APIError):
    """No verified response. Retry only safe reads, never an order creation."""


class IncompleteSearch(APIError):
    pass


class ImageryError(SpotliteError):
    pass


class AnalyticsError(SpotliteError):
    pass
