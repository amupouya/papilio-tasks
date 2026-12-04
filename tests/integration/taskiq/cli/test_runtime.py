import os
import signal
from contextlib import ExitStack
from os import environ
from pathlib import Path
from subprocess import STDOUT, Popen, TimeoutExpired, run
from sysconfig import get_path
from textwrap import dedent
from time import monotonic, sleep
from uuid import uuid4

import pytest

_CLI = Path(
    get_path("scripts"), "papilio-tasks.exe" if os.name == "nt" else "papilio-tasks"
)


def _close(process: Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=8)
    except TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=3)


def _wait_for_output(
    process: Popen[bytes], log: Path, marker: str, count: int = 1
) -> None:
    until = monotonic() + 15
    output = log.read_text()
    while (
        output.count(marker) < count and process.poll() is None and monotonic() < until
    ):
        sleep(0.05)
        output = log.read_text()
    assert output.count(marker) >= count, output


@pytest.mark.skipif(os.name != "posix", reason="Exercises POSIX SIGTERM shutdown.")
def test_cli_runs_worker_and_beat_over_redis(tmp_path: Path) -> None:
    redis_url = environ.get("PAPILIO_TEST_REDIS_URL")
    if redis_url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run the CLI integration test.")

    application = tmp_path / "application"
    application.mkdir()
    module = application / "runtime.py"
    module.write_text(
        dedent("""\
        from datetime import UTC, datetime
        from os import environ

        from taskiq import TaskiqEvents, TaskiqState
        from papilio_tasks.taskiq.brokers.redis_list import ListQueueBroker
        from papilio_tasks.taskiq.middlewares import TaskLoggingMiddleware
        from papilio_tasks.taskiq.schedulers.composition import At, ScheduleRouter, Scheduler
        from papilio_tasks.taskiq.schedulers.sources.redis import ListRedisScheduleSource

        broker = ListQueueBroker(environ["PAPILIO_TEST_REDIS_URL"], queue_name=environ["PAPILIO_CLI_QUEUE"])
        broker.with_middlewares(TaskLoggingMiddleware())

        @broker.on_event(TaskiqEvents.WORKER_STARTUP)
        async def ready(state: TaskiqState) -> None:
            print("worker ready", flush=True)

        @broker.on_event(TaskiqEvents.WORKER_SHUTDOWN)
        async def worker_closed(state: TaskiqState) -> None:
            print("worker closed", flush=True)

        @broker.on_event(TaskiqEvents.CLIENT_SHUTDOWN)
        async def beat_closed(state: TaskiqState) -> None:
            print("beat closed", flush=True)

        @broker.task
        async def invoice(value: int) -> None:
            if value < 0:
                raise ValueError("Invalid invoice number")
            print(f"invoice {value}", flush=True)

        class Schedules(ListRedisScheduleSource):
            async def shutdown(self) -> None:
                await super().shutdown()
                print("schedule source closed", flush=True)

        def create_scheduler() -> Scheduler:
            schedules = ScheduleRouter()
            schedules.add(invoice, At(datetime.now(UTC)), 42)
            schedules.add(invoice, At(datetime.now(UTC)), -1)
            store = Schedules(environ["PAPILIO_TEST_REDIS_URL"], prefix=environ["PAPILIO_CLI_QUEUE"] + ":schedules")
            scheduler = Scheduler(broker, sources=[store])
            scheduler.include_router(schedules)
            return scheduler

        invalid = object()
        """)
    )
    environment = dict(environ, PAPILIO_CLI_QUEUE=f"papilio-cli-{uuid4().hex}")
    options = ["--app-dir", str(application)]
    worker_log = tmp_path / "worker.log"
    beat_log = tmp_path / "beat.log"

    with ExitStack() as stack:
        with worker_log.open("wb") as stream:
            worker = Popen(
                [
                    _CLI,
                    "broker",
                    "run",
                    "runtime:broker",
                    "--workers",
                    "2",
                    "--max-async-tasks",
                    "2",
                    "--max-prefetch",
                    "1",
                    *options,
                ],
                cwd=tmp_path,
                env=environment,
                stdout=stream,
                stderr=STDOUT,
                start_new_session=True,
            )
        stack.callback(_close, worker)
        _wait_for_output(worker, worker_log, "worker ready", count=2)

        with beat_log.open("wb") as stream:
            beat = Popen(
                [
                    _CLI,
                    "scheduler",
                    "beat",
                    "runtime:create_scheduler",
                    "--update-interval",
                    "1",
                    *options,
                ],
                cwd=tmp_path,
                env=environment,
                stdout=stream,
                stderr=STDOUT,
                start_new_session=True,
            )
        stack.callback(_close, beat)
        _wait_for_output(worker, worker_log, "Task runtime:invoice succeeded in")
        _wait_for_output(worker, worker_log, "Task runtime:invoice failed in")

        beat.terminate()
        assert beat.wait(timeout=8) == 0, beat_log.read_text()
        beat_output = beat_log.read_text()
        assert "Sending task" in beat_output
        assert "Task runtime:invoice succeeded in" not in beat_output
        assert "beat closed" in beat_output
        assert "schedule source closed" in beat_output
        assert "\x1b[" not in beat_output
        worker.terminate()
        assert worker.wait(timeout=8) == 0, worker_log.read_text()
        output = worker_log.read_text()
        assert "Executing task" in output
        assert output.count("Task runtime:invoice succeeded in") == 1
        assert output.count("Task runtime:invoice failed in") == 1
        assert "ValueError: Invalid invoice number" in output
        assert output.count("invoice 42") == 1
        assert output.count("worker closed") == 2
        assert "\x1b[" not in output

    invalid = run(
        [_CLI, "scheduler", "beat", "runtime:invalid", *options],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        timeout=8,
        text=True,
        check=False,
    )
    assert invalid.returncode == 1
    assert "TaskiqScheduler" in invalid.stderr


def test_cli_reports_worker_import_failure_at_native_retry_limit(
    tmp_path: Path,
) -> None:
    failed = run(
        [
            _CLI,
            "broker",
            "run",
            "missing_papilio_application:broker",
            "--workers",
            "1",
            "--max-fails",
            "1",
        ],
        cwd=tmp_path,
        capture_output=True,
        timeout=10,
        text=True,
        check=False,
    )
    assert failed.returncode != 0
    assert "ModuleNotFoundError" in failed.stderr
    assert "Max restarts reached" in failed.stderr
