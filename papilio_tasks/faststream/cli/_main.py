import sys
from argparse import ArgumentParser
from collections.abc import Sequence
from importlib.metadata import version

from ..._cli.banner import show_banner

_NAME = "papilio-faststream"


def _parser() -> ArgumentParser:
    parser = ArgumentParser(
        prog=_NAME, description="Run FastStream workers and outbox relays."
    )
    installed_version = version("papilio-tasks")
    parser.add_argument("-V", "--version", action="version", version=installed_version)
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
        from typer.main import get_group
    except ModuleNotFoundError as error:
        if error.name not in {"faststream", "typer"}:
            raise
        parser.exit(2, f"{_NAME}: install papilio-tasks[faststream-cli].\n")

    from ._logging import cli_logging

    commands = get_group(cli)
    runner = commands.commands["run"]
    callback = runner.callback
    assert callback is not None
    mode = "FastStream worker" if route.group == "worker" else "FastStream outbox relay"

    def run_with_banner(*, app: str, **options: object) -> object:
        show_banner(mode, app)
        with cli_logging(use_defaults=options.get("log_config") is None):
            return callback(app=app, **options)

    runner.callback = run_with_banner

    commands.main(["run", *arguments[2:]], prog_name=f"{_NAME} {route.group}")
    return 0
