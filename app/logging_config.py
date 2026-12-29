import json
import logging
import sys
from contextvars import ContextVar, Token
from datetime import datetime, timezone
from typing import Any

correlation_id_ctx: ContextVar[str | None] = ContextVar("correlation_id", default=None)
tenant_id_ctx: ContextVar[str | None] = ContextVar("tenant_id", default=None)
lead_id_ctx: ContextVar[str | None] = ContextVar("lead_id", default=None)

_STANDARD_RECORD_ATTRS = frozenset(
    {
        "name",
        "msg",
        "args",
        "levelname",
        "levelno",
        "pathname",
        "filename",
        "module",
        "exc_info",
        "exc_text",
        "stack_info",
        "lineno",
        "funcName",
        "created",
        "msecs",
        "relativeCreated",
        "thread",
        "threadName",
        "processName",
        "process",
        "message",
        "taskName",
        "event",
        "correlation_id",
        "tenant_id",
        "lead_id",
    }
)


class StructuredJSONFormatter(logging.Formatter):
    """Formats log records as single-line JSON with required observability keys."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(
                record.created, tz=timezone.utc
            ).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "correlation_id": getattr(record, "correlation_id", None)
            or correlation_id_ctx.get(),
            "tenant_id": getattr(record, "tenant_id", None) or tenant_id_ctx.get(),
            "lead_id": getattr(record, "lead_id", None) or lead_id_ctx.get(),
            "event": getattr(record, "event", None) or record.getMessage(),
        }

        message = record.getMessage()
        if message != payload["event"]:
            payload["message"] = message

        for key, value in record.__dict__.items():
            if key not in _STANDARD_RECORD_ATTRS and not key.startswith("_"):
                payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str)


def bind_log_context(
    *,
    correlation_id: str | None = None,
    tenant_id: str | None = None,
    lead_id: str | None = None,
) -> dict[str, tuple[ContextVar[str | None], Token[str | None]]]:
    tokens: dict[str, tuple[ContextVar[str | None], Token[str | None]]] = {}
    if correlation_id is not None:
        tokens["correlation_id"] = (
            correlation_id_ctx,
            correlation_id_ctx.set(str(correlation_id)),
        )
    if tenant_id is not None:
        tokens["tenant_id"] = (tenant_id_ctx, tenant_id_ctx.set(str(tenant_id)))
    if lead_id is not None:
        tokens["lead_id"] = (lead_id_ctx, lead_id_ctx.set(str(lead_id)))
    return tokens


def reset_log_context(
    tokens: dict[str, tuple[ContextVar[str | None], Token[str | None]]],
) -> None:
    for var, token in tokens.values():
        var.reset(token)


def configure_logging(level: str = "INFO") -> None:
    root = logging.getLogger()
    root.setLevel(level.upper())

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(StructuredJSONFormatter())

    root.handlers.clear()
    root.addHandler(handler)

    # Reduce noisy framework access logs while preserving app/worker JSON logs.
    for logger_name in ("uvicorn.access", "httpx", "httpcore"):
        logging.getLogger(logger_name).setLevel(logging.WARNING)
