from logging import Handler
from typing import IO


def terminal_handler(stream: IO[str]) -> Handler:
    """Render native records on the backend's chosen stream."""
    from papilio_cli import Terminal, log_handler

    terminal = Terminal(stderr=stream)
    return log_handler(console=terminal.err, show_time=False)
