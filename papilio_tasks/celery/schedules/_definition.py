from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from typing import TypeAlias

from ._native import BaseSchedule

Schedule: TypeAlias = int | float | timedelta | BaseSchedule


@dataclass(frozen=True, slots=True)
class Periodic:
    """Provide native Beat arguments, options and an optional entry name."""

    schedule: Schedule
    args: tuple[object, ...] = ()
    kwargs: Mapping[str, object] = field(default_factory=dict[str, object])
    options: Mapping[str, object] = field(default_factory=dict[str, object])
    name: str | None = None
