import os
from pathlib import Path
from subprocess import STDOUT, Popen, TimeoutExpired, run
from sys import executable
from uuid import uuid4

import pytest

from papilio_tasks.celery.brokers.rabbit import Exchange, Queue, RabbitApp


def test_native_worker_delivers_feature_tasks_on_their_queues(tmp_path: Path) -> None:
    url = os.environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL for real RabbitMQ tests.")

    exchange = f"papilio.celery.{uuid4().hex}"
    normal = f"{exchange}.billing"
    priority = f"{exchange}.priority"
    env = {**os.environ, "CELERY_TEST_EXCHANGE": exchange}
    tmp_path.joinpath("billing.py").write_text(
        """\
import os
from papilio_tasks.celery.brokers.rabbit import Exchange, Queue, RabbitRouter

name = os.environ["CELERY_TEST_EXCHANGE"]
exchange = Exchange(name, type="topic")
billing = Queue(f"{name}.billing", exchange=exchange, routing_key="billing")
priority = Queue(f"{name}.priority", exchange=exchange, routing_key="priority")
router = RabbitRouter(queue=billing)

@router.task(bind=True)
def issue(task, order_id):
    return [order_id, task.request.delivery_info["routing_key"]]

@router.task(bind=True, queue=priority)
def retry_payment(task, order_id):
    return [order_id, task.request.delivery_info["routing_key"]]
""",
        encoding="utf-8",
    )
    tmp_path.joinpath("jobs.py").write_text(
        """\
import os
from billing import name, router
from papilio_tasks.celery.brokers.rabbit import RabbitApp

app = RabbitApp(
    url=os.environ["PAPILIO_TEST_RABBITMQ_URL"],
    backend="rpc://",
    task_default_queue=f"{name}.default",
)
app.include_router(router)
""",
        encoding="utf-8",
    )

    logs = tmp_path / "worker.log"
    command = [
        executable,
        "-m",
        "celery",
        "-A",
        "jobs:app",
        "worker",
        f"--hostname={exchange}@%h",
        "--pool=solo",
        "--without-gossip",
        "--without-mingle",
        "--without-heartbeat",
        "--loglevel=INFO",
    ]
    with logs.open("w", encoding="utf-8") as output:
        worker = Popen(command, cwd=tmp_path, env=env, stdout=output, stderr=STDOUT)
        try:
            sender = run(
                [
                    executable,
                    "-c",
                    """\
from billing import issue, priority, retry_payment
from jobs import app

assert issue.delay("ORD-42").get(timeout=15) == ["ORD-42", "billing"]
assert retry_payment.delay("ORD-43").get(timeout=5) == ["ORD-43", "priority"]
sent = app.send_task("billing.issue", args=("ORD-44",))
assert sent.get(timeout=5) == ["ORD-44", "billing"]
sent = issue.apply_async(("ORD-45",), queue=priority.name)
assert sent.get(timeout=5) == ["ORD-45", "priority"]
""",
                ],
                cwd=tmp_path,
                env=env,
                capture_output=True,
                text=True,
                timeout=40,
                check=False,
            )
            assert sender.returncode == 0, (
                f"{sender.stderr}\n{logs.read_text(encoding='utf-8')}"
            )
        finally:
            if worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(timeout=10)
                except TimeoutExpired:
                    worker.kill()
                    worker.wait(timeout=5)

            with (
                RabbitApp(url, set_as_current=False) as app,
                app.connection() as connection,
            ):
                channel = connection.default_channel
                for name in (normal, priority, f"{exchange}.default"):
                    queue = Queue(name, channel=channel)
                    queue.delete()
                for name in (exchange, f"{exchange}.default"):
                    entity = Exchange(name, channel=channel)
                    entity.delete()
