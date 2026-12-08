from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, TypeAlias

from typing_extensions import TypedDict

from ._native import BaseSchedule

if TYPE_CHECKING:
    from celery.canvas import Signature
    from kombu import Connection, Exchange, Producer, Queue

Schedule: TypeAlias = int | float | timedelta | BaseSchedule


class PublishOptions(TypedDict, total=False, extra_items=object):
    """Celery send options forwarded by Beat to the task or app."""

    task_id: str | None
    producer: Producer | None
    link: Signature[object] | Sequence[Signature[object]] | None
    link_error: Signature[object] | Sequence[Signature[object]] | None
    shadow: str | None
    connection: Connection
    countdown: float
    eta: datetime
    expires: float | datetime
    retry: bool
    retry_policy: Mapping[str, object]
    queue: str | Queue
    exchange: str | Exchange
    routing_key: str
    priority: int
    serializer: str
    compression: str
    headers: Mapping[str, object]
    ignore_result: bool
    time_limit: int
    soft_time_limit: int


@dataclass(frozen=True, slots=True)
class Periodic:
    """Provide native Beat arguments, options and an optional entry name."""

    schedule: Schedule
    args: tuple[object, ...] = ()
    kwargs: Mapping[str, object] = field(default_factory=dict[str, object])
    options: PublishOptions = field(default_factory=PublishOptions)
    name: str | None = None
