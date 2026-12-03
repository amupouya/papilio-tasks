from asyncio import run, timeout
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from datetime import date
from functools import partial
from importlib.util import find_spec
from os import environ
from typing import Protocol, cast
from uuid import uuid4

import pytest
from pydantic import BaseModel
from taskiq import AsyncResultBackend, TaskiqResult
from taskiq.exceptions import ResultGetError

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryBroker
from papilio_tasks.taskiq.results.reader import open_results

_Factory = Callable[[], AsyncResultBackend[object]]


class Invoice(BaseModel):
    number: int
    issued_on: date


class _BucketAdmin(Protocol):
    async def create_bucket(self, *, Bucket: str) -> object: ...


async def _factories(
    adapter: str, endpoint: str, bucket: str, access_key: str, secret_key: str
) -> tuple[_Factory, _Factory]:
    if adapter == "taskiq-sqs":
        from papilio_tasks.taskiq.results.s3.capo import S3Bucket, S3ResultBackend

        options = S3Bucket(name=bucket, is_declare=True)

        # Papilio imports taskiq-sqs 0.1.0 with its required Taskiq compatibility aliases.
        from taskiq_sqs import S3ResultBackend as NativeBackend

        return (
            partial(
                S3ResultBackend[object],
                options,
                base_path="billing/results",
                endpoint_url=endpoint,
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
            ),
            partial(
                NativeBackend[object],
                options,
                base_path="billing/results",
                endpoint_url=endpoint,
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
            ),
        )

    from aiobotocore.session import (  # pyright: ignore[reportMissingTypeStubs]
        get_session,  # pyright: ignore[reportUnknownVariableType]
    )
    from taskiq_aio_sqs import S3Backend

    from papilio_tasks.taskiq.results.s3.aio import S3ResultBackend

    session = get_session()
    context = session.create_client(  # pyright: ignore[reportUnknownMemberType]
        "s3",
        endpoint_url=endpoint,
        region_name="us-east-1",
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )
    async with cast(AbstractAsyncContextManager[_BucketAdmin], context) as admin:
        await admin.create_bucket(Bucket=bucket)
    return (
        partial(
            S3ResultBackend[object],
            bucket,
            base_path="billing/results",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
        ),
        partial(
            S3Backend[object],
            bucket,
            base_path="billing/results",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
        ),
    )


@pytest.mark.parametrize("adapter", ["taskiq-sqs", "taskiq-aio-sqs"])
def test_s3_preserves_native_result_records_with_a_detached_reader(
    adapter: str,
) -> None:
    endpoint = environ.get("PAPILIO_TEST_S3_URL")
    if endpoint is None:
        pytest.skip("Set PAPILIO_TEST_S3_URL to run the S3 integration test.")
    if find_spec(adapter.replace("-", "_")) is None:
        pytest.skip(f"This installation does not include {adapter}.")

    access_key = environ["PAPILIO_TEST_S3_ACCESS_KEY"]
    secret_key = environ["PAPILIO_TEST_S3_SECRET_KEY"]

    async def verify(url: str) -> None:
        async with timeout(15):
            bucket = f"papilio-results-{uuid4().hex}"
            backend, native_backend = await _factories(
                adapter, url, bucket, access_key, secret_key
            )
            native = native_backend()
            await native.startup()
            try:
                legacy = TaskiqResult[object](
                    is_err=False, return_value=7, execution_time=0.1
                )
                await native.set_result("existing", legacy)
            finally:
                await native.shutdown()

            def broker_factory() -> InMemoryBroker:
                broker = InMemoryBroker(await_inplace=True)
                return broker.with_result_backend(backend())

            async def invoice(value: int) -> Invoice:
                if value < 0:
                    raise ValueError("Invalid invoice")
                return Invoice(number=value, issued_on=date(2026, 12, 4))

            app = InMemoryApp(broker_factory=broker_factory)
            app.include_tasks(invoice)
            async with app.run() as runner:
                invoice_task = runner.task(invoice)
                good = await invoice_task.kiq(42)
                bad = await invoice_task.kiq(-1)

            async with open_results(backend) as reader:
                successful = reader.task(good.task_id, return_type=Invoice)
                assert await successful.is_ready()
                result = await successful.wait_result(timeout=2)
                assert result.raise_for_error().return_value == Invoice(
                    number=42, issued_on=date(2026, 12, 4)
                )
                assert (
                    await successful.get_result()
                ).return_value == result.return_value

                stored = reader.task("existing", return_type=int)
                assert (await stored.get_result()).return_value == 7

                failed = reader.task(bad.task_id)
                error_result = await failed.get_result()
                assert error_result.is_err
                with pytest.raises(ValueError, match="Invalid invoice"):
                    error_result.raise_for_error()

                missing = reader.task("missing")
                assert not await missing.is_ready()
                with pytest.raises(ResultGetError):
                    await missing.get_result()

            async with open_results(native_backend) as reader:
                native_result = await reader.task(good.task_id).get_result()
                assert native_result.return_value == {
                    "number": 42,
                    "issued_on": "2026-12-04",
                }

    run(verify(endpoint))


def test_capo_can_reopen_after_missing_bucket_error() -> None:
    endpoint = environ.get("PAPILIO_TEST_S3_URL")
    if endpoint is None or find_spec("taskiq_sqs") is None:
        pytest.skip("This test requires the Capo extra and the S3 integration service.")

    from papilio_tasks.taskiq.results.s3.capo import S3Bucket, S3ResultBackend

    async def verify(url: str) -> None:
        from taskiq_sqs.exceptions import BucketNotFoundError

        bucket = S3Bucket(name=f"papilio-results-{uuid4().hex}", is_declare=False)
        backend = S3ResultBackend[object](
            bucket,
            endpoint_url=url,
            aws_access_key_id=environ["PAPILIO_TEST_S3_ACCESS_KEY"],
            aws_secret_access_key=environ["PAPILIO_TEST_S3_SECRET_KEY"],
        )
        async with timeout(8):
            with pytest.raises(BucketNotFoundError):
                async with open_results(lambda: backend):
                    pytest.fail("A missing provisioned bucket must fail startup.")
            bucket["is_declare"] = True
            async with open_results(lambda: backend) as reader:
                assert not await reader.task("missing").is_ready()

    run(verify(endpoint))
