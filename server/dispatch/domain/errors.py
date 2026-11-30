"""Помилки предметної області. Шар api перетворює їх на HTTP-статуси (api/errors.py)."""


class DomainError(Exception):
    slug = "error"
    title = "Error"

    def __init__(self, detail: str | None = None) -> None:
        super().__init__(self.title)
        self.detail = detail


class NotFound(DomainError):
    slug, title = "not-found", "Not found"


class DistrictNotFound(NotFound):
    slug, title = "district-not-found", "District not found"


class UserRequired(DomainError):
    slug, title = "unauthorized", "User required"


class NoFreeTeam(DomainError):
    slug, title = "no-free-team", "No free team"


class BadCursor(DomainError):
    slug, title = "bad-cursor", "Malformed cursor"


class IdempotencyKeyRequired(DomainError):
    slug, title = "idempotency-key-required", "Idempotency-Key required"


class IdempotencyKeyInvalid(DomainError):
    slug, title = "idempotency-key-invalid", "Invalid Idempotency-Key"


class IdempotencyKeyInProgress(DomainError):
    slug, title = "idempotency-key-in-progress", "Request with this key is in progress"


class IdempotencyKeyReused(DomainError):
    slug, title = "idempotency-key-reused", "Idempotency-Key reused with another body"


class QueueFull(DomainError):
    slug, title = "queue-full", "Queue is full"


class DuplicateRequest(DomainError):
    slug, title = "duplicate-request", "Request already accepted"


class ComputeFailed(DomainError):
    slug, title = "compute-failed", "Computation failed"


class BadCredentials(DomainError):
    slug, title = "bad-credentials", "Wrong login or password"


class Forbidden(DomainError):
    slug, title = "forbidden", "Not allowed for this role"


class ForbiddenFields(DomainError):
    slug, title = "forbidden-fields", "These fields cannot be changed"


class PreconditionRequired(DomainError):
    slug, title = "precondition-required", "If-Match required"


class PreconditionFailed(DomainError):
    slug, title = "precondition-failed", "Version is out of date"


class WrongState(DomainError):
    slug, title = "wrong-state", "Not allowed in the current state"


class TicketInvalid(DomainError):
    slug, title = "ticket-invalid", "Ticket is invalid or used"


class CursorGone(DomainError):
    slug, title = "cursor-gone", "Cursor is too old"


class StaleGeneration(DomainError):
    slug, title = "stale-generation", "Generation is stale or not registered"


class ReportNotReady(DomainError):
    slug, title = "report-not-ready", "Report is not ready"


class ServiceDraining(DomainError):
    slug, title = "service-draining", "Service is shutting down"
