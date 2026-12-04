from collections.abc import Sequence

from taskiq.cli.worker.args import WorkerArgs
from taskiq.cli.worker.run import run_worker

from ._banner import show_banner
from ._validation import UsageError, command_name, validate_target


def run(command: str, arguments: Sequence[str]) -> int:
    """Run Taskiq's multiprocess worker with the native CLI options."""
    with command_name(command):
        config = WorkerArgs.from_cli(arguments)
    validate_target(config.broker)
    if config.workers < 1:
        raise UsageError("--workers must be at least one.")
    show_banner("Taskiq worker", config.broker)
    status = run_worker(config)
    return 0 if status is None else status
