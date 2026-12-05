import os
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from subprocess import STDOUT, Popen, TimeoutExpired
from sysconfig import get_path
from time import monotonic, sleep
from uuid import uuid4

import pytest

from papilio_tasks.celery.brokers.rabbit import Exchange, Queue, RabbitApp


@contextmanager
def _process(
    cwd: Path, log: Path, env: dict[str, str], arguments: list[str]
) -> Generator[Popen[str], None, None]:
    filename = "papilio-celery.exe" if os.name == "nt" else "papilio-celery"
    cli = Path(get_path("scripts"), filename)
    with log.open("w", encoding="utf-8") as output:
        process = Popen(
            [cli, *arguments], cwd=cwd, env=env, stdout=output, stderr=STDOUT, text=True
        )
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def test_installed_worker_and_beat_deliver_a_scheduled_task(tmp_path: Path) -> None:
    url = os.environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL for real RabbitMQ tests.")

    name = f"papilio.celery.beat.{uuid4().hex}"
    env = {**os.environ, "CELERY_TEST_QUEUE": name, "NO_COLOR": "1"}
    tmp_path.joinpath("jobs.py").write_text(
        """\
import os
from pathlib import Path
from papilio_tasks.celery.brokers.rabbit import RabbitApp, RabbitRouter
from papilio_tasks.celery.schedules import Periodic

router = RabbitRouter()

@router.task(schedule=Periodic(1.0, args=("delivered",)))
def mark(value: str) -> None:
    Path("delivered.txt").write_text(value, encoding="utf-8")

app = RabbitApp(
    url=os.environ["PAPILIO_TEST_RABBITMQ_URL"],
    task_default_queue=os.environ["CELERY_TEST_QUEUE"],
)
app.include_router(router)
""",
        encoding="utf-8",
    )
    worker_log = tmp_path / "worker.log"
    beat_log = tmp_path / "beat.log"
    worker_args = [
        "worker",
        "run",
        "jobs:app",
        f"--hostname={name}@%h",
        "--pool=solo",
        "--without-gossip",
        "--without-mingle",
        "--loglevel=INFO",
    ]
    beat_args = [
        "scheduler",
        "beat",
        "jobs:app",
        "--schedule=beat.db",
        "--max-interval=1",
        "--loglevel=INFO",
    ]
    worker_text = beat_text = ""
    try:
        with (
            _process(tmp_path, worker_log, env, worker_args) as worker,
            _process(tmp_path, beat_log, env, beat_args) as beat,
        ):
            deadline = monotonic() + 15
            while (
                monotonic() < deadline and worker.poll() is None and beat.poll() is None
            ):
                worker_text = worker_log.read_text(encoding="utf-8")
                beat_text = beat_log.read_text(encoding="utf-8")
                if "jobs.mark" in worker_text and "succeeded" in worker_text:
                    break
                sleep(0.1)
            assert "succeeded" in worker_text, f"{worker_text}\n{beat_text}"
            assert "Sending due task jobs.mark" in beat_text
            assert "\x1b[" not in worker_text + beat_text
            assert (
                tmp_path.joinpath("delivered.txt").read_text(encoding="utf-8")
                == "delivered"
            )
    finally:
        with (
            RabbitApp(url, set_as_current=False) as app,
            app.connection() as connection,
        ):
            channel = connection.default_channel
            queue = Queue(name, channel=channel)
            queue.delete()
            exchange = Exchange(name, channel=channel)
            exchange.delete()
