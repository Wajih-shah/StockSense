"""Domain errors raised by the service layer and mapped to HTTP status codes."""


class DomainError(Exception):
    status_code = 400
    code = "bad_request"

    def __init__(self, message: str, **context):
        super().__init__(message)
        self.message = message
        self.context = context


class NotFoundError(DomainError):
    status_code = 404
    code = "not_found"


class ConflictError(DomainError):
    """Business-rule conflict: insufficient stock, invalid state transition, duplicates."""

    status_code = 409
    code = "conflict"


class InsufficientStockError(ConflictError):
    code = "insufficient_stock"


class InvalidStateError(ConflictError):
    code = "invalid_state_transition"


class DuplicateError(ConflictError):
    code = "duplicate"


class UnprocessableError(DomainError):
    status_code = 422
    code = "unprocessable"
