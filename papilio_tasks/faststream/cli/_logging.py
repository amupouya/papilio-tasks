import sys
from collections.abc import Generator, Mapping
from contextlib import ExitStack, contextmanager
from importlib.util import find_spec
from logging import Formatter, Logger, getLogger
from os import environ
from typing import IO, TYPE_CHECKING

from faststream._internal.logger import DefaultLoggerStorage
from faststream._internal.logger.formatter import ColourizedFormatter

from ..._cli.logging import terminal_handler

if TYPE_CHECKING:
    from faststream import FastStream

_CLI_LOGGING = "_PAPILIO_FASTSTREAM_CLI_LOGGING"


@contextmanager
def cli_logging(*, use_defaults: bool) -> Generator[None, None, None]:
    """Carry default terminal logging into FastStream's spawned workers."""
    if not use_defaults:
        yield
        return

    previous = environ.get(_CLI_LOGGING)
    environ[_CLI_LOGGING] = "1"
    try:
        with format_native_logs({getLogger("faststream"): sys.stderr}):
            yield
    finally:
        if previous is None:
            environ.pop(_CLI_LOGGING)
        else:
            environ[_CLI_LOGGING] = previous


@contextmanager
def application_logging(app: "FastStream") -> Generator[None, None, None]:
    if environ.get(_CLI_LOGGING) != "1":
        yield
        return

    loggers: dict[Logger, IO[str]] = {getLogger("faststream"): sys.stderr}
    for broker in app.brokers:
        storage = broker.config.logger.params_storage
        if isinstance(storage, DefaultLoggerStorage):
            logger = storage.get_logger(context=broker.context)
            if isinstance(logger, Logger):
                loggers[logger] = sys.stdout

    with format_native_logs(loggers):
        yield


@contextmanager
def format_native_logs(
    loggers: Mapping[Logger, IO[str]],
) -> Generator[None, None, None]:
    """Style the default FastStream handlers while retaining their native fields."""
    use_color = (
        not environ.get("NO_COLOR")
        and environ.get("TERM") != "dumb"
        and environ.get("FASTSTREAM_CLI_RICH_MODE", "rich") == "rich"
        and find_spec("papilio_cli") is not None
    )
    with ExitStack() as restore:
        for logger, stream in loggers.items():
            for handler in tuple(logger.handlers):
                formatter = handler.formatter
                if not isinstance(formatter, ColourizedFormatter):
                    continue
                if not use_color or not stream.isatty():
                    restore.callback(
                        setattr, formatter, "use_colors", formatter.use_colors
                    )
                    formatter.use_colors = False
                    continue

                # The native format starts with the timestamp and level. Keep its
                # transport context and message under the Rich level column.
                native_format = formatter._fmt  # pyright: ignore[reportPrivateUsage]
                if native_format is None:
                    continue
                _, separator, message_format = native_format.partition(" - ")
                if not separator:
                    continue
                rich_handler = terminal_handler(stream)
                rich_handler.setFormatter(Formatter(message_format))
                rich_handler.setLevel(handler.level)
                for log_filter in handler.filters:
                    rich_handler.addFilter(log_filter)
                logger.removeHandler(handler)
                logger.addHandler(rich_handler)
                restore.callback(rich_handler.close)
                restore.callback(logger.addHandler, handler)
                restore.callback(logger.removeHandler, rich_handler)
        yield
