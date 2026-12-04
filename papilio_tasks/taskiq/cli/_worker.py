from collections.abc import Sequence

from taskiq.cli.worker.args import WorkerArgs
from taskiq.cli.worker.run import run_worker

from ..._cli.banner import show_banner
from ._logging import terminal_logging
from ._validation import UsageError, command_name, validate_target


def run(command: str, arguments: Sequence[str]) -> int:
    """Run Taskiq's multiprocess worker with the native CLI options."""
    with command_name(command):
        config = WorkerArgs.from_cli(arguments)
    validate_target(config.broker)
    if config.workers < 1:
        raise UsageError("--workers must be at least one.")
    show_banner("Taskiq worker", config.broker)
    use_default_format = config.log_format == WorkerArgs.log_format
    level = (
        config.log_level.value
        if config.configure_logging and use_default_format
        else None
    )
    with terminal_logging(level) as enabled:
        if enabled and config.receiver == WorkerArgs.receiver:
            config.configure_logging = False
            config.receiver = "papilio_tasks.taskiq.cli._receiver:TerminalReceiver"
            config.receiver_arg.append(
                ("_papilio_log_level", str(config.log_level.value))
            )
        status = run_worker(config)
    return 0 if status is None else status
