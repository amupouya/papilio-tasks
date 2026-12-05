import os
from collections.abc import Generator
from contextlib import contextmanager
from importlib.util import find_spec
from json import loads
from pathlib import Path
from subprocess import STDOUT, Popen, TimeoutExpired, run
from sys import executable
from sysconfig import get_path
from time import monotonic, sleep
from uuid import uuid4

import pytest

from papilio_tasks.celery.brokers.rabbit import Exchange, Queue, RabbitApp


def _cli() -> Path:
    filename = "papilio-celery.exe" if os.name == "nt" else "papilio-celery"
    return Path(get_path("scripts"), filename)


@contextmanager
def _process(
    cwd: Path, log: Path, env: dict[str, str], arguments: list[str]
) -> Generator[Popen[str], None, None]:
    with log.open("w", encoding="utf-8") as output:
        process = Popen(
            [_cli(), *arguments],
            cwd=cwd,
            env=env,
            stdout=output,
            stderr=STDOUT,
            text=True,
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
    worker_name = f"{name}@papilio-test"
    worker_args = [
        "worker",
        "run",
        "jobs:app",
        f"--hostname={worker_name}",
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
            inspected = run(
                [
                    _cli(),
                    "native",
                    "-A",
                    "jobs:app",
                    "inspect",
                    "registered",
                    "--json",
                    f"--destination={worker_name}",
                    "--timeout=5",
                ],
                cwd=tmp_path,
                env=env,
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            assert inspected.returncode == 0, inspected.stderr
            assert "jobs.mark" in loads(inspected.stdout)[worker_name]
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


def test_installed_gevent_worker_patches_before_loading_the_app(tmp_path: Path) -> None:
    if not os.environ.get("PAPILIO_TEST_REDIS_URL") or find_spec("gevent") is None:
        pytest.skip("Requires Redis and the celery-gevent extra.")

    name = f"papilio.celery.gevent.{uuid4().hex}"
    env = {**os.environ, "CELERY_TEST_QUEUE": name, "NO_COLOR": "1"}
    tmp_path.joinpath("multi.py").write_text(
        """\
from os import environ
from pathlib import Path
from time import monotonic, sleep

from gevent.monkey import is_module_patched

from papilio_tasks.celery.brokers.redis_list import RedisListApp, RedisListRouter

patched_at_import = is_module_patched("time")
router = RedisListRouter(queue=environ["CELERY_TEST_QUEUE"])

@router.task()
def rendezvous(label: str, peer: str) -> str:
    if not patched_at_import:
        raise RuntimeError("The gevent patch was missing when the app was loaded")
    Path(label).touch()
    deadline = monotonic() + 6
    while monotonic() < deadline:
        if Path(peer).is_file():
            return label
        sleep(0.02)
    raise TimeoutError(f"Peer task {peer} did not run concurrently")

url = environ["PAPILIO_TEST_REDIS_URL"]
app = RedisListApp(url, backend=url, task_default_queue=environ["CELERY_TEST_QUEUE"])
app.include_router(router)
""",
        encoding="utf-8",
    )
    log = tmp_path / "gevent.log"
    arguments = ["worker", "run", "multi", "--pool=gevent", "--concurrency=2"]
    send = """\
from multi import rendezvous

first = rendezvous.delay("first", "second")
second = rendezvous.delay("second", "first")
try:
    assert first.get(timeout=12) == "first"
    assert second.get(timeout=12) == "second"
finally:
    first.forget()
    second.forget()
"""
    with _process(tmp_path, log, env, arguments):
        sent = run(
            [executable, "-c", send],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert sent.returncode == 0, f"{sent.stderr}\n{log.read_text(encoding='utf-8')}"
