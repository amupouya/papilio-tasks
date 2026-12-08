from __future__ import annotations

import datetime
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from typing_extensions import TypedDict

if TYPE_CHECKING:
    import celery.app.control
    import celery.app.events
    import kombu
    from celery.app.amqp import AMQP
    from celery.app.log import Logging
    from celery.app.registry import TaskRegistry
    from celery.app.task import Task
    from celery.backends.base import Backend
    from celery.loaders.base import BaseLoader


class AppOptions(TypedDict, total=False, extra_items=object):
    """Celery constructor and initial configuration keywords."""

    main: str | None
    loader: str | type[BaseLoader] | None
    backend: str | type[Backend] | None
    amqp: str | type[AMQP] | None
    events: str | type[celery.app.events.Events] | None
    log: str | type[Logging] | None
    control: str | type[celery.app.control.Control] | None
    set_as_current: bool
    tasks: str | type[TaskRegistry] | None
    include: list[str] | tuple[str, ...] | None
    changes: dict[str, Any] | None
    config_source: object
    fixups: list[str] | None
    task_cls: str | type[Task[..., object]] | None
    autofinalize: bool
    namespace: str | None
    strict_typing: bool
    imports: list[str] | tuple[str, ...] | None
    broker_connection_retry: bool
    broker_connection_max_retries: int
    broker_channel_error_retry: bool
    broker_login_method: str
    broker_transport_options: dict[str, Any]
    broker_connection_retry_on_startup: bool
    broker_connection_timeout: float
    result_backend_transport_options: dict[str, Any] | None
    result_extended: bool
    # Celery accepts seconds and None in addition to the stub's timedelta.
    result_expires: float | datetime.timedelta | None
    beat_schedule: dict[str, Any] | None
    task_queues: Sequence[kombu.Queue] | None
    task_default_queue: str
    task_default_exchange: str
    task_default_exchange_type: str
    task_default_routing_key: str
    task_default_delivery_mode: str
    task_create_missing_queues: bool
    task_routes: dict[Any, Any] | Sequence[Any]
    task_acks_late: bool
    task_time_limit: int
    task_soft_time_limit: int
    task_track_started: bool
    task_serializer: str
    worker_prefetch_multiplier: int
    worker_max_tasks_per_child: int
    worker_concurrency: int
    worker_max_memory_per_child: int
    worker_disable_rate_limits: bool
    worker_cancel_long_running_tasks_on_connection_loss: bool
    worker_hijack_root_logger: bool
    worker_log_format: str
    worker_task_log_format: str
    worker_redirect_stdouts: bool
    worker_redirect_stdouts_level: str
    config_source_silent: bool
