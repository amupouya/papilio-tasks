import os
from pathlib import Path
from subprocess import run
from sys import executable

import pytest


def test_redbeat_reloads_dynamic_changes_and_dispatches_after_resume(
    tmp_path: Path,
) -> None:
    if not os.environ.get("PAPILIO_TEST_REDIS_URL"):
        pytest.skip("Set PAPILIO_TEST_REDIS_URL for real RedBeat tests.")

    verification = """\
import os
from datetime import timedelta
from threading import Event
from uuid import uuid4

from celery.beat import Service
from celery.contrib.testing.worker import start_worker
from celery.schedules import schedule
from celery.signals import beat_init
from redbeat import RedBeatScheduler, RedBeatSchedulerEntry
from redis import Redis
from papilio_tasks.celery.brokers.memory import InMemoryApp, InMemoryRouter
from papilio_tasks.celery.schedules.redbeat import RedBeatStore

url = os.environ["PAPILIO_TEST_REDIS_URL"]
prefix = f"papilio:celery:redbeat:{uuid4().hex}:"
received = Event()
router = InMemoryRouter(queue="reporting")

@router.task(name="reporting.refresh")
def refresh():
    received.set()

try:
    with InMemoryApp(
        redbeat_redis_url=url,
        redbeat_redis_options={},
        redbeat_key_prefix=prefix,
    ) as app:
        app.include_router(router)
        last = app.now() - timedelta(seconds=30)
        seeded = RedBeatSchedulerEntry(
            name="refresh", task="reporting.refresh", schedule=schedule(60),
            last_run_at=last, app=app,
        )
        seeded.save()
        store = RedBeatStore(app)
        assert store.get("refresh").last_run_at == last
        assert not store.pause("refresh").enabled
        updated = store.reschedule("refresh", 5)
        assert not updated.enabled
        assert updated.schedule.seconds == 5
        assert updated.last_run_at == last

        beat = Service(app, scheduler_cls=RedBeatScheduler)
        scheduler = beat.scheduler
        beat_init.send(sender=beat)
        assert scheduler.lock is not None
        try:
            with start_worker(app, pool="solo", perform_ping_check=False, shutdown_timeout=10):
                scheduler.tick()
                assert not received.wait(0.2)
                assert store.resume("refresh").enabled
                scheduler.tick()
                assert received.wait(8)
                assert store.get("refresh").last_run_at > last
        finally:
            scheduler.close()
finally:
    with Redis.from_url(url) as client:
        keys = list(client.scan_iter(match=f"{prefix}*"))
        if keys:
            client.delete(*keys)
"""
    verified = run(
        [executable, "-c", verification],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert verified.returncode == 0, verified.stderr
