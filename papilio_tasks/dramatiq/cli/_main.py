import sys
from argparse import ArgumentParser
from collections.abc import Sequence
from contextlib import redirect_stderr
from importlib.metadata import version
from importlib.util import find_spec
from os import environ

from ..._cli.banner import show_banner

_NAME = "papilio-dramatiq"


def _parser() -> ArgumentParser:
    parser = ArgumentParser(prog=_NAME, description="Run Dramatiq workers.")
    parser.add_argument(
        "-V", "--version", action="version", version=version("papilio-tasks")
    )
    groups = parser.add_subparsers(dest="group", metavar="{worker}")
    worker = groups.add_parser("worker", help="Run a Dramatiq worker.")
    commands = worker.add_subparsers(required=True)
    commands.add_parser("run", add_help=False, help="Run a configured broker.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run workers with Dramatiq's native arguments, processes, and logging."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    parser = _parser()
    route = parser.parse_args(arguments[:2])
    if route.group is None:
        parser.print_help()
        return 0

    try:
        from dramatiq.cli import main as run_worker  # pyright: ignore[reportUnknownVariableType]
        from dramatiq.cli import make_argument_parser
    except ModuleNotFoundError as error:
        if error.name != "dramatiq":
            raise
        parser.exit(2, f"{_NAME}: install papilio-tasks[dramatiq-cli].\n")

    native_parser = make_argument_parser()
    native_parser.prog = f"{_NAME} worker run"
    config = native_parser.parse_args(arguments[2:])
    show_banner("Dramatiq worker", config.broker)
    stream = sys.stderr
    if (
        config.log_file
        or config.skip_logging
        or not stream.isatty()
        or environ.get("NO_COLOR")
        or environ.get("TERM") == "dumb"
        or find_spec("rich") is None
    ):
        return run_worker(config)  # pyright: ignore[reportUnknownVariableType]

    from ._logging import TerminalLogs

    with redirect_stderr(TerminalLogs(stream)):
        return run_worker(config)  # pyright: ignore[reportUnknownVariableType]
