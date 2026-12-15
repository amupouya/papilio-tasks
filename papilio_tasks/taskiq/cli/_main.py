import sys
from argparse import ArgumentParser
from collections.abc import Sequence
from importlib.metadata import version
from importlib.util import find_spec

from ._validation import UsageError

_NAME = "papilio-tasks"


def _parser() -> ArgumentParser:
    parser = ArgumentParser(
        prog=_NAME, description="Run Taskiq workers and schedulers with Papilio Tasks."
    )
    parser.add_argument(
        "-V", "--version", action="store_true", help="Show the installed version."
    )
    groups = parser.add_subparsers(dest="group", metavar="{broker,scheduler}")

    broker = groups.add_parser("broker", help="Manage worker processes.")
    broker_commands = broker.add_subparsers(dest="command", required=True)
    broker_commands.add_parser("run", add_help=False, help="Run a worker.")

    scheduler = groups.add_parser("scheduler", help="Manage scheduler processes.")
    scheduler_commands = scheduler.add_subparsers(dest="command", required=True)
    scheduler_commands.add_parser("beat", add_help=False, help="Dispatch due tasks.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Route a Papilio command and pass its remaining arguments to Taskiq."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    parser = _parser()
    route = parser.parse_args(arguments[:2])
    if route.version:
        installed_version = version(_NAME)
        print(installed_version)
        return 0
    if route.group is None:
        parser.print_help()
        return 0
    if find_spec("taskiq") is None:
        parser.exit(
            2, f"{_NAME}: install papilio-tasks[taskiq] or the selected broker extra.\n"
        )

    command = f"{_NAME} {route.group} {route.command}"
    command_arguments = arguments[2:]
    try:
        if route.group == "broker":
            from ._worker import run

            return run(command, command_arguments)
        from ._scheduler import beat

        return beat(command, command_arguments)
    except UsageError as error:
        parser.exit(2, f"{command}: error: {error}\n")
