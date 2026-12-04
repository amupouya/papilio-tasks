from logging import INFO
from typing import TYPE_CHECKING

from faststream import FastStream

from .cli._logging import application_logging

if TYPE_CHECKING:
    from dishka.provider import BaseProvider
    from faststream._internal.basic_types import SettingField
    from faststream.types import BrokerMiddleware


class App(FastStream):
    async def run(
        self,
        log_level: int = INFO,
        run_extra_options: "dict[str, SettingField] | None" = None,
        sleep_time: float = 0.1,
    ) -> None:
        with application_logging(self):
            await super().run(log_level, run_extra_options, sleep_time)

    def add_middleware(self, middleware: "BrokerMiddleware") -> None:
        """Append middleware to the brokers currently attached to this app."""
        for broker in self.brokers:
            broker.add_middleware(middleware)

    def use_dishka(self, *providers: "BaseProvider") -> None:
        """Set up a Dishka container owned by this application."""
        from .dependencies.dishka import setup_dishka
        from .dependencies.dishka._native import make_async_container

        container = make_async_container(*providers)
        setup_dishka(container, self, finalize_container=True)
