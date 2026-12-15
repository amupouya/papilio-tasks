import asyncio
import signal
from collections.abc import Sequence
from math import isfinite
from types import FrameType

from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler

from ..._cli.banner import show_banner
from ._logging import terminal_logging
from ._validation import UsageError, command_name, validate_target


def beat(command: str, arguments: Sequence[str]) -> int:
    """Run Taskiq's scheduler with native options and graceful termination."""
    with command_name(command):
        config = SchedulerArgs.from_cli(arguments)
    target = config.scheduler
    if isinstance(target, str):
        validate_target(target)
    for name, value in (
        ("--update-interval", config.update_interval),
        ("--loop-interval", config.loop_interval),
        ("--send-timeout", config.send_timeout),
    ):
        if value is not None and (not isfinite(value) or value <= 0):
            raise UsageError(f"{name} must be finite and positive.")
    if isinstance(target, str):
        show_banner("Taskiq beat", target)
    level = config.log_level.value if config.configure_logging else None
    with terminal_logging(level):
        server = _serve(config)
        asyncio.run(server)
    return 0


async def _serve(config: SchedulerArgs) -> None:
    loop = asyncio.get_running_loop()
    runtime = asyncio.current_task()
    assert runtime is not None
    stopping = False

    def stop(_signum: int, _frame: FrameType | None) -> None:
        nonlocal stopping
        if not stopping:
            stopping = True
            loop.call_soon_threadsafe(runtime.cancel)

    signals = (signal.SIGINT, signal.SIGTERM)
    previous = {signum: signal.signal(signum, stop) for signum in signals}
    try:
        await run_scheduler(config)
    except asyncio.CancelledError:
        # Taskiq handles cancellation in the dispatch loop. A stop during startup
        # can escape after Taskiq rolls back the sources it has already started.
        if not stopping:
            raise
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
