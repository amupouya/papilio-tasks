from os import environ
from pathlib import Path
from subprocess import run
from sys import executable

import pytest


def test_azure_storage_queues_delivers_router_and_override_routes(
    tmp_path: Path,
) -> None:
    if not environ.get("PAPILIO_TEST_AZURE_QUEUE_URL"):
        pytest.skip("Set PAPILIO_TEST_AZURE_QUEUE_URL for Azurite queue delivery.")

    verification = """\
from os import environ
from time import monotonic, sleep
from uuid import uuid4

from azure.core.exceptions import ServiceRequestError, ServiceResponseError
from azure.storage.queue import QueueServiceClient
from celery.contrib.testing.worker import start_worker

from papilio_tasks.celery.brokers.azure_storage_queues import (
    AzureStorageQueuesApp,
    AzureStorageQueuesRouter,
)

endpoint = environ["PAPILIO_TEST_AZURE_QUEUE_URL"]
key = environ["PAPILIO_TEST_AZURE_QUEUE_KEY"]
prefix = f"papilio-{uuid4().hex}-"
router = AzureStorageQueuesRouter(queue="billing")

@router.task(bind=True, acks_late=True)
def invoice(task, number: str):
    return [number, task.request.delivery_info["routing_key"]]

@router.task(bind=True, queue="reports")
def report(task, number: str):
    return [number, task.request.delivery_info["routing_key"]]

credential = {"account_name": "devstoreaccount1", "account_key": key}
with QueueServiceClient(endpoint, credential=credential, retry_total=0) as service:
    deadline = monotonic() + 10
    while True:
        try:
            list(service.list_queues(name_starts_with=prefix))
            break
        except (ServiceRequestError, ServiceResponseError):
            if monotonic() >= deadline:
                raise
            sleep(0.2)

    try:
        with AzureStorageQueuesApp(
            f"azurestoragequeues://{key}@{endpoint}",
            backend="cache+memory://",
            broker_transport_options={"queue_name_prefix": prefix},
            task_default_queue="billing",
            worker_enable_remote_control=False,
        ) as app:
            app.include_router(router)
            with start_worker(
                app, pool="solo", perform_ping_check=False, shutdown_timeout=12
            ):
                assert invoice.delay("INV-42").get(timeout=8) == ["INV-42", "billing"]
                assert report.delay("INV-42").get(timeout=8) == ["INV-42", "reports"]
                rerouted = invoice.apply_async(("INV-43",), queue="reports")
                assert rerouted.get(timeout=8) == ["INV-43", "reports"]
            queues = {queue.name for queue in service.list_queues(name_starts_with=prefix)}
            assert queues == {f"{prefix}billing", f"{prefix}reports"}
    finally:
        for queue in service.list_queues(name_starts_with=prefix):
            service.delete_queue(queue.name)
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
