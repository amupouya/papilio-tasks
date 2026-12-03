import sys
from collections.abc import Generator
from contextlib import contextmanager


class UsageError(ValueError):
    """Report invalid command arguments before starting the runtime."""


@contextmanager
def command_name(name: str) -> Generator[None, None, None]:
    """Set the program name used by Taskiq's native argument parser."""
    original = sys.argv[0]
    sys.argv[0] = name
    try:
        yield
    finally:
        sys.argv[0] = original


def validate_target(target: str) -> None:
    module, separator, attribute = target.partition(":")
    if not separator or not module or not attribute or ":" in attribute:
        raise UsageError("Use a module:object target.")
