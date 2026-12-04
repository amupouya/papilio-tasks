from typing import TYPE_CHECKING

from faststream import FastStream

if TYPE_CHECKING:
    from dishka.provider import BaseProvider


class App(FastStream):
    def use_dishka(self, *providers: "BaseProvider") -> None:
        """Set up a Dishka container owned by this application."""
        from ..dependencies.dishka import setup_dishka
        from ..dependencies.dishka._native import make_async_container

        container = make_async_container(*providers)
        setup_dishka(container, self, finalize_container=True)
