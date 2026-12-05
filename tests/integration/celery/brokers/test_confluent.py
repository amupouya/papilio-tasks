import os
from pathlib import Path
from subprocess import run
from sys import executable

import pytest


def test_confluent_routes_deliver_to_native_kafka_topics(tmp_path: Path) -> None:
    if not os.environ.get("PAPILIO_TEST_KAFKA_BOOTSTRAP_SERVERS"):
        pytest.skip("Set PAPILIO_TEST_KAFKA_BOOTSTRAP_SERVERS for real Kafka tests.")

    verification = """\
import os
from uuid import uuid4

from celery.contrib.testing.worker import start_worker
from confluent_kafka.admin import AdminClient, NewTopic
from papilio_tasks.celery.brokers.confluent import ConfluentApp, ConfluentRouter

address = os.environ["PAPILIO_TEST_KAFKA_BOOTSTRAP_SERVERS"]
prefix = f"papilio-{uuid4().hex}"
billing, exports = f"{prefix}-billing", f"{prefix}-exports"
admin = AdminClient({"bootstrap.servers": address})
declarations = [NewTopic(name, num_partitions=1, replication_factor=1) for name in (billing, exports)]
created = []
try:
    for name, result in admin.create_topics(declarations).items():
        result.result(timeout=15)
        created.append(name)

    router = ConfluentRouter(queue=billing)

    @router.task(bind=True)
    def invoice(task, order_id):
        return [order_id, task.request.delivery_info["routing_key"]]

    @router.task(bind=True, queue=exports)
    def report(task, order_id):
        return [order_id, task.request.delivery_info["routing_key"]]

    with ConfluentApp(
        url=f"confluentkafka://{address}",
        backend="cache+memory://",
        task_default_queue=billing,
        broker_transport_options={"allow_create_topics": False, "wait_time_seconds": 0.25},
        worker_enable_remote_control=False,
    ) as app:
        app.include_router(router)
        with start_worker(app, pool="solo", perform_ping_check=False, shutdown_timeout=20):
            assert invoice.delay("ORD-42").get(timeout=15) == ["ORD-42", billing]
            assert report.delay("ORD-42").get(timeout=8) == ["ORD-42", exports]
            result = invoice.apply_async(("ORD-43",), queue=exports)
            assert result.get(timeout=8) == ["ORD-43", exports]
finally:
    if created:
        for result in admin.delete_topics(created).values():
            result.result(timeout=10)
"""
    verified = run(
        [executable, "-c", verification],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=55,
    )
    assert verified.returncode == 0, verified.stderr
