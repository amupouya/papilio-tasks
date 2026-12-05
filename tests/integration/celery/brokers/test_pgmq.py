import os
from pathlib import Path
from subprocess import run
from sys import executable

import pytest


def test_pgmq_module_queues_and_native_delayed_delivery(tmp_path: Path) -> None:
    if not os.environ.get("PAPILIO_TEST_PGMQ_DSN"):
        pytest.skip("Set PAPILIO_TEST_PGMQ_DSN for a provisioned PGMQ test database.")

    verification = """\
import os
from time import monotonic, sleep
from uuid import uuid4

from celery.contrib.testing.worker import start_worker
from pgmq import PGMQueue
from papilio_tasks.celery.brokers.pgmq import PGMQApp, PGMQRouter, Queue

dsn = os.environ["PAPILIO_TEST_PGMQ_DSN"]
url = "pgmq://" + dsn.split("://", 1)[1]
prefix = f"papilio_{uuid4().hex[:20]}"
billing, priority = f"{prefix}_billing", f"{prefix}_priority"
fifo = Queue(priority, queue_arguments={"x-pgmq-fifo-index": True})
router = PGMQRouter(queue=billing)

@router.task(bind=True, acks_late=True)
def issue(task, order_id):
    return [order_id, task.request.delivery_info["routing_key"]]

@router.task(bind=True, queue=fifo)
def expedited(task, order_id):
    return [order_id, task.request.delivery_info["routing_key"], monotonic()]

client = PGMQueue(conn_string=dsn, init_extension=False, pool_size=2)
try:
    with PGMQApp(
        url=url,
        backend="cache+memory://",
        task_default_queue=billing,
        broker_transport_options={
            "init_extension": False, "pool_size": 2, "wait_time_seconds": 1,
        },
    ) as app:
        app.include_router(router)
        with start_worker(app, pool="solo", perform_ping_check=False, shutdown_timeout=10):
            assert issue.delay("ORD-42").get(timeout=8) == ["ORD-42", billing]
            started = monotonic()
            sent = expedited.apply_async(
                ("ORD-43",), DelaySeconds=2, MessageGroupId="billing",
            )
            order_id, destination, executed = sent.get(timeout=10)
            assert (order_id, destination) == ("ORD-43", priority)
            assert executed - started >= 1.8
        deadline = monotonic() + 5
        while client.metrics(billing).queue_length and monotonic() < deadline:
            sleep(0.1)
        assert client.metrics(billing).queue_length == 0
        assert client.metrics(priority).queue_length == 0
finally:
    for queue in (billing, priority):
        client.drop_queue(queue)
    client.close()
"""
    verified = run(
        [executable, "-c", verification],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=40,
    )
    assert verified.returncode == 0, verified.stderr
