import sys
from argparse import ArgumentParser
from collections.abc import Sequence
from importlib.metadata import version

_NAME = "papilio-faststream"


def _parser() -> ArgumentParser:
    parser = ArgumentParser(
        prog=_NAME, description="Run FastStream workers and outbox relays."
    )
    parser.add_argument(
        "-V", "--version", action="version", version=version("papilio-tasks")
    )
    groups = parser.add_subparsers(dest="group", metavar="{worker,outbox}")
    worker = groups.add_parser("worker", help="Run an event consumer.")
    commands = worker.add_subparsers(required=True)
    commands.add_parser("run", add_help=False, help="Run a FastStream application.")
    outbox = groups.add_parser("outbox", help="Run an outbox relay.")
    commands = outbox.add_subparsers(required=True)
    commands.add_parser("run", add_help=False, help="Run a configured outbox relay.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Delegate worker and relay execution to the native FastStream runner."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    parser = _parser()
    route = parser.parse_args(arguments[:2])
    if route.group is None:
        parser.print_help()
        return 0

    try:
        from faststream.cli import cli
    except ModuleNotFoundError as error:
        if error.name not in {"faststream", "typer"}:
            raise
        parser.exit(2, f"{_NAME}: install papilio-tasks[faststream-cli].\n")

    cli(["run", *arguments[2:]], prog_name=f"{_NAME} {route.group}")
    return 0
