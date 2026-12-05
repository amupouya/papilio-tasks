import os
from pathlib import Path
from subprocess import run
from sys import executable

import pytest


def test_sqs_standard_fifo_and_native_deduplication(tmp_path: Path) -> None:
    if not os.environ.get("PAPILIO_TEST_SQS_URL"):
        pytest.skip("Set PAPILIO_TEST_SQS_URL for ElasticMQ tests.")

    tmp_path.joinpath("billing.py").write_text(
        """\
import os
from pathlib import Path
from papilio_tasks.celery.brokers.sqs import SQSRouter

router = SQSRouter(queue=os.environ["CELERY_TEST_STANDARD"])

@router.task
def issue(order_id: str) -> None:
    Path("standard.txt").write_text(order_id, encoding="utf-8")

@router.task(queue=os.environ["CELERY_TEST_FIFO"])
def notify(order_id: str) -> None:
    with Path("fifo.txt").open("a", encoding="utf-8") as results:
        results.write(order_id + "\\n")
""",
        encoding="utf-8",
    )
    tmp_path.joinpath("jobs.py").write_text(
        """\
import json
import os
from billing import router
from papilio_tasks.celery.brokers.sqs import SQSApp

app = SQSApp(
    url=os.environ["CELERY_TEST_BROKER"],
    broker_transport_options={
        "region": "us-east-1",
        "is_secure": False,
        "wait_time_seconds": 1,
        "predefined_queues": json.loads(os.environ["CELERY_TEST_QUEUES"]),
    },
    task_default_queue=os.environ["CELERY_TEST_STANDARD"],
)
app.include_router(router)
""",
        encoding="utf-8",
    )

    verification = """\
import json
import os
from pathlib import Path
from subprocess import Popen, STDOUT, TimeoutExpired
from sys import executable
from time import monotonic, sleep
from urllib.parse import urlparse
from uuid import uuid4

import boto3

endpoint = os.environ["PAPILIO_TEST_SQS_URL"]
address = urlparse(endpoint).netloc
client = boto3.client(
    "sqs", endpoint_url=endpoint, region_name="us-east-1",
    aws_access_key_id="papilio_test", aws_secret_access_key="papilio_test",
)
prefix = f"papilio-{uuid4().hex}"
standard = f"{prefix}-billing"
fifo = f"{prefix}-billing.fifo"
queues = {}
try:
    queues[standard] = client.create_queue(QueueName=standard)
    queues[fifo] = client.create_queue(QueueName=fifo, Attributes={"FifoQueue": "true"})
    predefined = {name: {"url": entry["QueueUrl"]} for name, entry in queues.items()}
    os.environ.update(
        CELERY_TEST_STANDARD=standard,
        CELERY_TEST_FIFO=fifo,
        CELERY_TEST_BROKER=f"sqs://papilio_test:papilio_test@{address}",
        CELERY_TEST_QUEUES=json.dumps(predefined),
    )
    from billing import issue, notify
    from jobs import app

    issue.delay("ORD-42")
    send_options = {"MessageGroupId": "billing", "MessageDeduplicationId": "invoice-42"}
    notify.apply_async(("ORD-42",), **send_options)
    notify.apply_async(("duplicate",), **send_options)
    fifo_url = predefined[fifo]["url"]
    response = client.receive_message(
        QueueUrl=fifo_url, WaitTimeSeconds=2, MaxNumberOfMessages=10,
        MessageSystemAttributeNames=["All"],
    )
    received, = response["Messages"]
    assert received["Attributes"]["MessageGroupId"] == "billing"
    assert received["Attributes"]["MessageDeduplicationId"] == "invoice-42"
    client.change_message_visibility(
        QueueUrl=fifo_url, ReceiptHandle=received["ReceiptHandle"], VisibilityTimeout=0,
    )

    log = Path("worker.log")
    command = [
        executable, "-m", "celery", "-A", "jobs:app", "worker",
        "--pool=solo", "--without-gossip", "--without-mingle", "--without-heartbeat",
        "--loglevel=INFO",
    ]
    with log.open("w", encoding="utf-8") as output:
        worker = Popen(command, stdout=output, stderr=STDOUT)
        try:
            deadline = monotonic() + 15
            while monotonic() < deadline and worker.poll() is None:
                text = log.read_text(encoding="utf-8")
                if sum("succeeded" in line for line in text.splitlines()) >= 2:
                    break
                sleep(0.1)
            assert Path("standard.txt").read_text(encoding="utf-8") == "ORD-42"
            assert Path("fifo.txt").read_text(encoding="utf-8") == "ORD-42\\n"
        except Exception as error:
            raise AssertionError(log.read_text(encoding="utf-8")) from error
        finally:
            if worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(timeout=10)
                except TimeoutExpired:
                    worker.kill()
                    worker.wait(timeout=5)

    assert set(app.amqp.queues.consume_from) == {standard, fifo}
finally:
    for queue in queues.values():
        client.delete_queue(QueueUrl=queue["QueueUrl"])
"""
    verified = run(
        [executable, "-c", verification],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=45,
    )
    assert verified.returncode == 0, verified.stderr
