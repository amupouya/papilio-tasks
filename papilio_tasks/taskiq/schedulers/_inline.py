from collections.abc import Mapping
from typing import TYPE_CHECKING, cast

from .triggers import Cron, Interval

if TYPE_CHECKING:
    from taskiq import AsyncBroker

_STATE_KEY = "papilio_inline_schedules"


def store_inline_schedules(
    broker: "AsyncBroker", schedules: dict[str, Cron | Interval]
) -> None:
    broker.state[_STATE_KEY] = schedules


def inline_schedules(broker: "AsyncBroker") -> Mapping[str, Cron | Interval]:
    value = broker.state.get(_STATE_KEY, {})
    return cast("Mapping[str, Cron | Interval]", value)
