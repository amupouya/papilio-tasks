from os import environ
from pathlib import Path
from subprocess import run
from sys import executable

import pytest


def test_rabbit_distinguishes_redelivery_and_retry_after_worker_loss(
    tmp_path: Path,
) -> None:
    if not environ.get("PAPILIO_TEST_RABBITMQ_URL"):
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL for real RabbitMQ tests.")

    verification = """\
from os import _exit, environ
from pathlib import Path
from uuid import uuid4

from billiard.exceptions import WorkerLostError
from celery.contrib.testing.worker import start_worker

from papilio_tasks.celery.brokers.rabbit import Exchange, Queue, RabbitApp, RabbitRouter

destination = f"papilio.celery.worker-loss.{uuid4().hex}"
router = RabbitRouter(queue=destination)

@router.task(bind=True, acks_late=True, reject_on_worker_lost=True)
def requeue(task):
    entered = Path("entered")
    if not entered.exists():
        entered.touch()
        _exit(71)
    return [task.request.id, task.request.delivery_info["redelivered"], task.request.retries]

@router.task(
    bind=True, acks_late=False, retry_on_worker_lost=True,
    max_retries=1, default_retry_delay=0,
)
def retry(task, always_exit: bool = False):
    if always_exit:
        with Path("failed-attempts").open("a") as attempts:
            print(task.request.retries, file=attempts)
    if always_exit or task.request.retries == 0:
        _exit(71)
    return [task.request.id, task.request.delivery_info["redelivered"], task.request.retries]

results = Path.cwd() / "results"
results.mkdir()
with RabbitApp(
    environ["PAPILIO_TEST_RABBITMQ_URL"],
    backend=results.as_uri(),
    task_default_queue=destination,
    worker_lost_wait=1.0,
    worker_enable_remote_control=False,
) as app:
    app.include_router(router)
    try:
        with start_worker(
            app, pool="prefork", concurrency=1,
            perform_ping_check=False, shutdown_timeout=12,
        ):
            redelivered = requeue.delay()
            assert redelivered.get(timeout=12) == [redelivered.id, True, 0]
            retried = retry.delay()
            assert retried.get(timeout=12) == [retried.id, False, 1]
            exhausted = retry.delay(always_exit=True)
            assert isinstance(exhausted.get(timeout=15, propagate=False), WorkerLostError)
            assert exhausted.failed()
            assert Path("failed-attempts").read_text().splitlines() == ["0", "1"]
    finally:
        with app.connection() as connection:
            channel = connection.default_channel
            Queue(destination, channel=channel).delete()
            Exchange(destination, channel=channel).delete()
"""
    verified = run(
        [executable, "-I", "-c", verification],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=66,
    )
    assert verified.returncode == 0, verified.stderr
