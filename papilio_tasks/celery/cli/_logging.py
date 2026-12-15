import sys
from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from importlib.util import find_spec
from logging import Logger, StreamHandler

from celery.app.defaults import NAMESPACES
from celery.app.log import TaskFormatter
from celery.signals import (
    after_setup_logger,
    after_setup_task_logger,
    beat_init,
    celeryd_init,
)
from celery.utils.log import ColorFormatter

from ..._cli.banner import show_banner
from ..._cli.logging import terminal_handler

_WORKER_DEFAULTS = NAMESPACES["worker"]
_NATIVE_FORMATS = (
    _WORKER_DEFAULTS["log_format"].default,
    _WORKER_DEFAULTS["task_log_format"].default,
)


@contextmanager
def service_presentation(
    command: str, target: str, *, plain: bool
) -> Generator[None, None, None]:
    startup = celeryd_init if command == "worker" else beat_init
    mode = "Celery worker" if command == "worker" else "Celery beat"

    def banner(**_: object) -> None:
        show_banner(mode, target)

    startup.connect(banner)
    try:
        with _terminal_logging(enabled=not plain):
            yield
    finally:
        startup.disconnect(banner)


@contextmanager
def _terminal_logging(*, enabled: bool) -> Generator[None, None, None]:
    """Style Celery's default terminal handlers, retaining their task fields."""
    stream = sys.stderr
    if not enabled or not stream.isatty() or find_spec("papilio_cli") is None:
        yield
        return

    with ExitStack() as restore:

        def style(
            *,
            logger: Logger,
            logfile: object,
            colorize: bool,
            format: str | None = None,
            **_: object,
        ) -> None:
            if (
                logfile is not None
                or not colorize
                or format not in _NATIVE_FORMATS
                or format is None
            ):
                return
            for handler in tuple(logger.handlers):
                formatter = handler.formatter
                handler_type = type(handler)
                if handler_type is not StreamHandler or not isinstance(
                    formatter, ColorFormatter
                ):
                    continue
                message_format = format.replace("%(levelname)s/", "")
                formatter_class = (
                    TaskFormatter
                    if isinstance(formatter, TaskFormatter)
                    else ColorFormatter
                )
                message = formatter_class(message_format, use_color=False)
                message.datefmt = formatter.datefmt
                rich_handler = terminal_handler(stream)
                rich_handler.setFormatter(message)
                rich_handler.setLevel(handler.level)
                for log_filter in handler.filters:
                    rich_handler.addFilter(log_filter)
                logger.removeHandler(handler)
                logger.addHandler(rich_handler)
                restore.callback(rich_handler.close)
                restore.callback(logger.addHandler, handler)
                restore.callback(logger.removeHandler, rich_handler)

        for signal in (after_setup_logger, after_setup_task_logger):
            signal.connect(style)
            restore.callback(signal.disconnect, style)
        yield
