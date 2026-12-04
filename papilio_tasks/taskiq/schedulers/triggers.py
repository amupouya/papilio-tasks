from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TypeAlias

__all__ = ["At", "Cron", "Interval", "Trigger"]


@dataclass(frozen=True, slots=True, kw_only=True)
class _Trigger:
    schedule_id: str | None = None

    def __post_init__(self) -> None:
        if self.schedule_id == "":
            raise ValueError("A schedule ID must be nonempty.")


@dataclass(frozen=True, slots=True)
class Cron(_Trigger):
    """Run on a five-field cron expression in UTC or at the given offset."""

    expression: str
    offset: str | timedelta | None = None


@dataclass(frozen=True, slots=True)
class Interval(_Trigger):
    """Run on the first scheduler tick and repeat after a whole-second interval."""

    seconds: int | timedelta


@dataclass(frozen=True, slots=True)
class At(_Trigger):
    """Run once when the given datetime is due. Naive datetimes use UTC."""

    time: datetime


Trigger: TypeAlias = Cron | Interval | At
