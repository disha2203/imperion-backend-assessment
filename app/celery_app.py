from celery import Celery
from celery.signals import setup_logging

from app.config import settings
from app.logging_config import configure_logging

celery_app = Celery(
    "imperion_pipeline",
    broker=settings.broker_url,
    backend=settings.result_backend,
    include=["app.tasks"],
)

celery_app.conf.update(
    # Delivery guarantees & worker safety
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    # Explicit execution limits
    task_soft_time_limit=30,
    task_time_limit=45,
    # Safe serialization only (no pickle)
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    # Time handling
    timezone="UTC",
    enable_utc=True,
    # Broker reliability
    broker_connection_retry_on_startup=True,
    result_expires=3600,
    # Explicit queue routing
    task_default_queue="celery",
    task_routes={
        "app.tasks.qualify_lead_task": {"queue": "qualification"},
        "app.tasks.dispatch_crm_task": {"queue": "dispatch"},
        "app.tasks.reconcile_pending_events": {"queue": "reconciliation"},
    },
    # Periodic reconciliation sweep
    beat_schedule={
        "reconcile-pending-events": {
            "task": "app.tasks.reconcile_pending_events",
            "schedule": settings.RECONCILE_INTERVAL_SECONDS,
            "options": {"queue": "reconciliation"},
        }
    },
)


@setup_logging.connect
def _configure_celery_logging(**_kwargs) -> None:
    configure_logging(settings.LOG_LEVEL)
