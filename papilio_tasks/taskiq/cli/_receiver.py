from typing import Any

from taskiq.receiver import Receiver

from ._logging import install_terminal_logging


class TerminalReceiver(Receiver):
    """Set up logging in a fresh worker process before Taskiq starts listening."""

    def __init__(self, *, _papilio_log_level: str, **options: Any) -> None:
        level = int(_papilio_log_level)
        install_terminal_logging(level)
        super().__init__(**options)
