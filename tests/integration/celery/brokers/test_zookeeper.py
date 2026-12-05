from os import environ
from pathlib import Path
from subprocess import run
from sys import executable

import pytest


def test_zookeeper_router_delivers_through_native_queues(tmp_path: Path) -> None:
    if not environ.get("PAPILIO_TEST_ZOOKEEPER_HOST"):
        pytest.skip("Set PAPILIO_TEST_ZOOKEEPER_HOST for real ZooKeeper delivery.")

    verification = """\
from os import environ
from uuid import uuid4

from celery.contrib.testing.worker import start_worker
from kazoo.client import KazooClient

from papilio_tasks.celery.brokers.zookeeper import ZooKeeperApp, ZooKeeperRouter

host = environ["PAPILIO_TEST_ZOOKEEPER_HOST"]
namespace = f"/papilio-{uuid4().hex}"
router = ZooKeeperRouter(queue="billing")

@router.task(bind=True)
def invoice(task, order_id):
    return [order_id, task.request.delivery_info["routing_key"]]

@router.task(bind=True, queue="reports")
def report(task, order_id):
    return [order_id, task.request.delivery_info["routing_key"]]

client = KazooClient(hosts=host)
try:
    client.start(timeout=15)
    client.ensure_path(namespace)
    try:
        with ZooKeeperApp(
            f"zookeeper://{host}{namespace}",
            backend="cache+memory://",
            task_default_queue="billing",
            worker_enable_remote_control=False,
        ) as app:
            app.include_router(router)
            with start_worker(
                app, pool="solo", perform_ping_check=False, shutdown_timeout=12
            ):
                assert invoice.delay("ORD-42").get(timeout=8) == ["ORD-42", "billing"]
                assert report.delay("ORD-42").get(timeout=8) == ["ORD-42", "reports"]
                rerouted = invoice.apply_async(("ORD-43",), queue="reports")
                assert rerouted.get(timeout=8) == ["ORD-43", "reports"]
    finally:
        client.delete(namespace, recursive=True)
finally:
    client.stop()
    client.close()
"""
    verified = run(
        [executable, "-I", "-c", verification],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert verified.returncode == 0, verified.stderr
