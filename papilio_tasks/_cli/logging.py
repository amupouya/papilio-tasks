from logging import Handler
from typing import IO


def terminal_handler(stream: IO[str]) -> Handler:
    """Render native log records with level names and Rich tracebacks."""
    from rich.console import Console
    from rich.logging import RichHandler

    console = Console(file=stream)
    return RichHandler(
        console=console,
        rich_tracebacks=True,
        show_time=False,
        show_path=False,
    )
