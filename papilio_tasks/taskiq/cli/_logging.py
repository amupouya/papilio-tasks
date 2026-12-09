import sys
from collections.abc import Generator
from contextlib import contextmanager
from importlib.util import find_spec
from logging import Handler, getLogger
from os import environ

from ..._cli.logging import terminal_handler


def install_terminal_logging(level: int | None) -> Handler | None:
    root = getLogger()
    if (
        level is None
        or root.handlers
        or not sys.stderr.isatty()
        or environ.get("NO_COLOR")
        or environ.get("TERM") == "dumb"
        or find_spec("papilio_cli") is None
    ):
        return None

    handler = terminal_handler(sys.stderr)
    root.addHandler(handler)
    root.setLevel(level)
    return handler


@contextmanager
def terminal_logging(level: int | None) -> Generator[bool, None, None]:
    root = getLogger()
    previous_level = root.level
    handler = install_terminal_logging(level)
    try:
        yield handler is not None
    finally:
        if handler is not None:
            root.removeHandler(handler)
            root.setLevel(previous_level)
            handler.close()
