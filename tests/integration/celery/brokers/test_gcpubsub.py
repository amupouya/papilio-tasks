import os
from pathlib import Path
from subprocess import run
from sys import executable

import pytest


def test_pubsub_router_delivers_through_native_grpc(tmp_path: Path) -> None:
    address = os.environ.get("PAPILIO_TEST_PUBSUB_EMULATOR_HOST")
    if not address:
        pytest.skip("Set PAPILIO_TEST_PUBSUB_EMULATOR_HOST for gRPC delivery tests.")

    env = dict(os.environ, PUBSUB_EMULATOR_HOST=address)
    env.pop("GOOGLE_APPLICATION_CREDENTIALS", None)
    verification = """\
import os
from uuid import uuid4

import grpc
from celery.contrib.testing.worker import start_worker

from papilio_tasks.celery.brokers.gcpubsub import PubSubApp, PubSubRouter

with grpc.insecure_channel(os.environ["PUBSUB_EMULATOR_HOST"]) as channel:
    grpc.channel_ready_future(channel).result(timeout=8)

router = PubSubRouter(queue="billing")

@router.task(bind=True, acks_late=True)
def invoice(task, order_id):
    return [order_id, task.request.delivery_info["routing_key"]]

@router.task(bind=True, queue="reports", acks_late=True)
def report(task, order_id):
    return [order_id, task.request.delivery_info["routing_key"]]

with PubSubApp(
    "gcpubsub://projects/papilio-tasks-probe",
    backend="cache+memory://",
    task_default_queue="billing",
    broker_transport_options={"queue_name_prefix": f"papilio-{uuid4().hex}-"},
    worker_enable_remote_control=False,
) as app:
    app.include_router(router)
    with start_worker(app, pool="solo", perform_ping_check=False, shutdown_timeout=15):
        assert invoice.delay("ORD-42").get(timeout=15) == ["ORD-42", "billing"]
        assert report.delay("ORD-42").get(timeout=15) == ["ORD-42", "reports"]
        rerouted = invoice.apply_async(("ORD-43",), queue="reports")
        assert rerouted.get(timeout=15) == ["ORD-43", "reports"]
"""
    verified = run(
        [executable, "-c", verification],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=65,
    )
    assert verified.returncode == 0, verified.stderr
