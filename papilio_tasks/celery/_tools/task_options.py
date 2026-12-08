from __future__ import annotations

import datetime
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from typing_extensions import TypedDict

if TYPE_CHECKING:
    from celery.app.task import Context, Task
    from celery.utils.threads import _LocalStack  # pyright: ignore[reportPrivateUsage]


class TaskOptions(TypedDict, total=False, extra_items=object):
    """Native Celery task attributes, including options from custom task classes."""

    base: type[Task[..., object]] | None
    pydantic: bool
    pydantic_strict: bool
    pydantic_context: dict[str, Any] | None
    pydantic_dump_kwargs: dict[str, Any] | None
    autoretry_for: Sequence[type[BaseException]]
    dont_autoretry_for: Sequence[type[BaseException]]
    retry_kwargs: dict[str, Any]
    retry_backoff: bool | int
    retry_backoff_max: int
    retry_jitter: bool
    typing: bool
    max_retries: int | None
    default_retry_delay: int
    rate_limit: str | None
    ignore_result: bool
    trail: bool
    send_events: bool
    store_errors_even_if_ignored: bool
    serializer: str
    time_limit: int | None
    soft_time_limit: int | None
    autoregister: bool
    track_started: bool
    acks_late: bool
    acks_on_failure_or_timeout: bool | None
    acks_on_failure: bool | None
    acks_on_timeout: bool | None
    reject_on_worker_lost: bool
    throws: tuple[type[Exception], ...]
    expires: float | datetime.datetime | None
    priority: int | None
    resultrepr_maxsize: int
    request_stack: _LocalStack[Context]
    abstract: bool
    after_return: Callable[..., Any]
    on_retry: Callable[..., Any]
