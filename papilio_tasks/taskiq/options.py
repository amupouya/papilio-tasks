from collections.abc import Mapping
from typing import TypedDict

from .schedulers.triggers import Cron, Interval

__all__ = ["TaskOptions"]


class TaskOptions(TypedDict, total=False):
    """Common task registration options, independent of broker selection."""

    name: str
    schedule: Cron | Interval
    labels: Mapping[str, object]
