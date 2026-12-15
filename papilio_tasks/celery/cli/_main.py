import os
import sys
from argparse import ArgumentParser
from collections.abc import Sequence
from importlib.metadata import version

_NAME = "papilio-celery"


def _parser() -> ArgumentParser:
    parser = ArgumentParser(
        prog=_NAME, description="Run Celery workers, beat and native commands."
    )
    installed_version = version("papilio-tasks")
    parser.add_argument("-V", "--version", action="version", version=installed_version)
    groups = parser.add_subparsers(dest="group")
    worker = groups.add_parser("worker", help="Run a worker with worker run APP.")
    worker.add_subparsers(required=True).add_parser("run", add_help=False)
    scheduler = groups.add_parser("scheduler", help="Run beat with scheduler beat APP.")
    scheduler.add_subparsers(required=True).add_parser("beat", add_help=False)
    groups.add_parser(
        "native", add_help=False, help="Pass arguments directly to Celery."
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run Celery with Papilio's startup and terminal presentation."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    parser = _parser()
    prefix_size = 1 if arguments[:1] == ["native"] else 2
    route = parser.parse_args(arguments[:prefix_size])
    if route.group is None:
        parser.print_help()
        return 0

    try:
        from ._runner import run_native
    except ModuleNotFoundError as error:
        if error.name != "celery":
            raise
        parser.exit(2, f"{_NAME}: install papilio-tasks[celery-cli].\n")

    options = arguments[prefix_size:]
    if route.group == "native":
        return run_native(options, prog_name=f"{_NAME} native")

    command = "worker" if route.group == "worker" else "beat"
    if options and options[0] in {"-h", "--help"}:
        return run_native([command, "--help"], prog_name=f"{_NAME} native")
    if not options or options[0].startswith("-"):
        parser.error(
            f"{route.group} requires an application target before Celery options."
        )

    target, *flags = options
    no_color = os.environ.get("NO_COLOR")
    plain = bool(no_color) or os.environ.get("TERM") == "dumb"
    global_options = ["--no-color"] if plain else []
    native_args = [*global_options, "--app", target, command, *flags]
    return run_native(
        native_args, prog_name=_NAME, service=(command, target), plain=plain
    )
