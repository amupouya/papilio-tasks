from os import environ
from pathlib import Path
from subprocess import run
from sys import executable

import pytest


def test_s3_preserves_native_results_for_an_independent_reader(tmp_path: Path) -> None:
    if not environ.get("PAPILIO_TEST_S3_URL"):
        pytest.skip("Set PAPILIO_TEST_S3_URL for the S3 integration test.")

    verification = """\
from contextlib import closing
from os import environ
from uuid import uuid4

import boto3
from celery.contrib.testing.worker import start_worker

from papilio_tasks.celery.brokers.memory import InMemoryApp, InMemoryRouter

bucket = f"papilio-celery-{uuid4().hex}"
prefix = "task-results/"
endpoint = environ["PAPILIO_TEST_S3_URL"]
credentials = dict(
    aws_access_key_id=environ["PAPILIO_TEST_S3_ACCESS_KEY"],
    aws_secret_access_key=environ["PAPILIO_TEST_S3_SECRET_KEY"],
)
config = dict(
    backend="s3://",
    s3_bucket=bucket,
    s3_endpoint_url=endpoint,
    s3_region="us-east-1",
    s3_base_path=prefix,
    s3_access_key_id=credentials["aws_access_key_id"],
    s3_secret_access_key=credentials["aws_secret_access_key"],
)
router = InMemoryRouter(queue="billing")

@router.task()
def invoice(number: int) -> dict[str, int]:
    if number < 0:
        raise ValueError("Invalid invoice number")
    return {"invoice": number}

s3_client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", **credentials)
with closing(s3_client) as storage:
    storage.create_bucket(Bucket=bucket)
    try:
        with InMemoryApp(**config) as app:
            app.include_router(router)
            with start_worker(
                app, pool="solo", perform_ping_check=False, shutdown_timeout=10
            ):
                success = invoice.delay(42)
                failure = invoice.delay(-1)
                assert success.get(timeout=8) == {"invoice": 42}
                assert isinstance(failure.get(timeout=8, propagate=False), ValueError)

        with InMemoryApp(**config) as reader:
            stored = reader.AsyncResult(success.id)
            assert stored.get(timeout=8) == {"invoice": 42}
            failed = reader.AsyncResult(failure.id)
            error = failed.get(timeout=8, propagate=False)
            assert isinstance(error, ValueError)
            assert str(error) == "Invalid invoice number"
            assert "ValueError: Invalid invoice number" in failed.traceback
            stored.forget()
            assert reader.AsyncResult(success.id).state == "PENDING"

        remaining = storage.list_objects_v2(Bucket=bucket)["Contents"]
        assert [item["Key"] for item in remaining] == [
            f"{prefix}celery-task-meta-{failure.id}"
        ]
    finally:
        for item in storage.list_objects_v2(Bucket=bucket).get("Contents", []):
            storage.delete_object(Bucket=bucket, Key=item["Key"])
        storage.delete_bucket(Bucket=bucket)
"""
    verified = run(
        [executable, "-I", "-c", verification],
        cwd=tmp_path,
        env=dict(environ, AWS_EC2_METADATA_DISABLED="true"),
        capture_output=True,
        text=True,
        check=False,
        timeout=45,
    )
    assert verified.returncode == 0, verified.stderr
