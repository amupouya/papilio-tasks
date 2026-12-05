import os
from collections.abc import Callable, Iterator
from pathlib import Path
from subprocess import STDOUT, Popen, TimeoutExpired, run
from sys import executable
from uuid import uuid4

import pytest
from redis.client import Redis

_redis_from_url: Callable[[str], Redis] = Redis.from_url  # pyright: ignore[reportUnknownMemberType,reportUnknownVariableType]


def test_redis_list_routes_and_canvas_across_feature_modules(tmp_path: Path) -> None:
    url = os.environ.get("PAPILIO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL for real Redis tests.")

    prefix = f"papilio:celery:{uuid4().hex}:"
    env = {**os.environ, "CELERY_TEST_PREFIX": prefix}
    tmp_path.joinpath("billing.py").write_text(
        """\
from papilio_tasks.celery.brokers.redis_list import RedisListRouter

router = RedisListRouter(queue="billing")

@router.task
def invoice(number: int) -> int:
    return number + 1

@router.task(bind=True, queue="priority")
def destination(task) -> str:
    return task.request.delivery_info["routing_key"]
""",
        encoding="utf-8",
    )
    tmp_path.joinpath("reporting.py").write_text(
        """\
from papilio_tasks.celery.brokers.redis_list import RedisListRouter

router = RedisListRouter(queue="reporting")

@router.task
def total(numbers: list[int]) -> int:
    return sum(numbers)
""",
        encoding="utf-8",
    )
    tmp_path.joinpath("jobs.py").write_text(
        """\
import os
from billing import router as billing
from reporting import router as reporting
from papilio_tasks.celery.brokers.redis_list import RedisListApp

url = os.environ["PAPILIO_TEST_REDIS_URL"]
prefix = os.environ["CELERY_TEST_PREFIX"]
app = RedisListApp(
    url=url,
    backend=url,
    broker_transport_options={"global_keyprefix": prefix},
    result_backend_transport_options={"global_keyprefix": prefix},
)
app.include_router(billing)
app.include_router(reporting)
""",
        encoding="utf-8",
    )

    log = tmp_path / "worker.log"
    try:
        run(
            [
                executable,
                "-c",
                "from jobs import app; app.send_task('billing.destination', task_id='probe')",
            ],
            cwd=tmp_path,
            env=env,
            check=True,
            timeout=15,
        )
        with _redis_from_url(url) as client:
            assert client.type(f"{prefix}priority") == b"list"

        with log.open("w", encoding="utf-8") as output:
            command = [
                executable,
                "-m",
                "celery",
                "-A",
                "jobs:app",
                "worker",
                f"--hostname=papilio-{uuid4().hex}@%h",
                "--pool=prefork",
                "--concurrency=2",
                "--without-gossip",
                "--without-mingle",
                "--queues=billing,reporting,priority",
            ]
            worker = Popen(command, cwd=tmp_path, env=env, stdout=output, stderr=STDOUT)
            try:
                sender = run(
                    [
                        executable,
                        "-c",
                        """\
from billing import destination, invoice
from jobs import app
from reporting import total
from papilio_tasks.celery.canvas import chain, chord, group

assert app.AsyncResult("probe").get(timeout=15) == "priority"
assert destination.apply_async(queue="billing").get(timeout=8) == "billing"
assert chain(invoice.s(1), invoice.s()).apply_async().get(timeout=8) == 3
jobs = group(invoice.s(1), invoice.s(2))
assert chord(jobs, total.s()).apply_async().get(timeout=8) == 5
""",
                    ],
                    cwd=tmp_path,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=45,
                    check=False,
                )
                assert sender.returncode == 0, (
                    f"{sender.stderr}\n{log.read_text(encoding='utf-8')}"
                )
            finally:
                if worker.poll() is None:
                    worker.terminate()
                    try:
                        worker.wait(timeout=10)
                    except TimeoutExpired:
                        worker.kill()
                        worker.wait(timeout=5)
    finally:
        with _redis_from_url(url) as client:
            scan: Callable[..., Iterator[bytes]] = client.scan_iter  # pyright: ignore[reportUnknownMemberType,reportUnknownVariableType]
            keys = list(scan(match=f"{prefix}*"))
            if keys:
                client.delete(*keys)
