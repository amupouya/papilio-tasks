from typing import TYPE_CHECKING

from faststream import FastStream

if TYPE_CHECKING:
    from dishka.provider import BaseProvider
    from faststream.types import BrokerMiddleware


class App(FastStream):
    def add_middleware(self, middleware: "BrokerMiddleware") -> None:
        """Append middleware to the brokers currently attached to this app."""
        for broker in self.brokers:
            broker.add_middleware(middleware)

    def use_dishka(self, *providers: "BaseProvider") -> None:
        """Set up a Dishka container owned by this application."""
        from ..dependencies.dishka import setup_dishka
        from ..dependencies.dishka._native import make_async_container

        container = make_async_container(*providers)
        setup_dishka(container, self, finalize_container=True)
