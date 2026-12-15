import sys
from collections.abc import Generator, Mapping
from contextlib import ExitStack, contextmanager
from importlib.util import find_spec
from logging import Formatter, Logger, LogRecord, getLogger
from os import environ
from typing import IO, TYPE_CHECKING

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
        logger = storage.get_logger(context=broker.context)
        if isinstance(logger, Logger) and logger.name.startswith("faststream.access."):
            loggers[logger] = sys.stdout

    with format_native_logs(loggers):
        yield


class _DeliveryFormatter(Formatter):
    """Let the native formatter render broker fields, leaving the level to Rich."""

    def __init__(self, native: Formatter, *, rich: bool) -> None:
        super().__init__()
        self.native = native
        self.rich = rich

    def formatMessage(self, record: LogRecord) -> str:
        record.asctime = self.native.formatTime(record, self.native.datefmt)
        # Apply the configured logging style without mutating the native
        # formatter or adding a second set of level colors.
        rendered = Formatter.formatMessage(self.native, record)
        if not self.rich:
            return rendered
        prefix, separator, body = rendered.partition(" - ")
        if (
            separator
            and prefix.removeprefix(record.asctime).strip() == record.levelname
        ):
            return body
        return rendered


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
                if formatter is None or not type(formatter).__module__.startswith(
                    "faststream."
                ):
                    continue
                rich = use_color and stream.isatty()
                delivery = _DeliveryFormatter(formatter, rich=rich)
                if not rich:
                    restore.callback(handler.setFormatter, formatter)
                    handler.setFormatter(delivery)
                    continue

                rich_handler = terminal_handler(stream)
                rich_handler.setFormatter(delivery)
                rich_handler.setLevel(handler.level)
                for log_filter in handler.filters:
                    rich_handler.addFilter(log_filter)
                logger.removeHandler(handler)
                logger.addHandler(rich_handler)
                restore.callback(rich_handler.close)
                restore.callback(logger.addHandler, handler)
                restore.callback(logger.removeHandler, rich_handler)
        yield
