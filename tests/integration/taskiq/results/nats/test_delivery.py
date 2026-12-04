from asyncio import run, sleep, timeout
from contextlib import aclosing
from functools import partial
from os import environ
from uuid import uuid4

import pytest
from nats.js.errors import InvalidBucketNameError
from taskiq.depends.progress_tracker import TaskProgress  # pyright: ignore[reportMissingTypeStubs]
from taskiq.receiver import Receiver
from taskiq_nats.result_backend import NATSObjectStoreResultBackend as NativeBackend

from papilio_tasks.taskiq.brokers.nats import (
    NatsApp,
    NatsRouter,
    PullBasedJetStreamBroker,
)
from papilio_tasks.taskiq.results.nats import (
    NATSObjectStoreResultBackend,
    ObjectStoreConfig,
)
from papilio_tasks.taskiq.results.reader import open_results


@pytest.fixture
def nats_url() -> str:
    url = environ.get("PAPILIO_TEST_NATS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_NATS_URL to run NATS result tests.")
    return url


def test_read_native_nats_results_and_progress_after_worker_shutdown(
    nats_url: str,
) -> None:
    name = f"papilio_results_{uuid4().hex}"
    config = ObjectStoreConfig(ttl=3.0)

    def backend() -> NATSObjectStoreResultBackend[object]:
        return NATSObjectStoreResultBackend(
            nats_url, bucket_name=name, bucket_config=config
        )

    def factory(*, subject: str) -> PullBasedJetStreamBroker:
        broker = PullBasedJetStreamBroker(
            nats_url, subject=subject, stream_name=f"{name}_jobs"
        )
        return broker.with_result_backend(backend())

    app = NatsApp(subject=f"{name}.billing", broker_factory=factory)
    billing = NatsRouter()

    @billing.task
    async def invoice(value: int) -> int:
        if value < 0:
            raise ValueError("Invalid invoice")
        return value

    app.include_router(billing)

    async def verify() -> None:
        worker = app.create_broker()
        worker.is_worker_process = True
        async with timeout(15):
            async with worker:
                async with app.producer() as producer:
                    good = await producer.send(invoice, value=42)
                    bad = await producer.send(invoice, value=-1)
                receiver = Receiver(worker, max_async_tasks=4)
                async with aclosing(worker.listen()) as deliveries:
                    for _ in range(2):
                        await receiver.callback(await anext(deliveries), raise_err=True)

            reopened: NATSObjectStoreResultBackend[object] = (
                NATSObjectStoreResultBackend(
                    nats_url,
                    bucket_name=name,
                    bucket_config=ObjectStoreConfig(ttl=30.0),
                )
            )
            async with open_results(lambda: reopened) as results:
                successful = results.task(good.task_id, return_type=int)
                jetstream = reopened.nats_jetstream
                before = await jetstream.stream_info(f"OBJ_{name}")
                assert before.config.max_age == 3.0
                assert await successful.is_ready()
                after = await jetstream.stream_info(f"OBJ_{name}")
                assert after.state.consumer_count == before.state.consumer_count
                assert await successful.get_progress() is None

                native = NativeBackend[object](nats_url, bucket_name=name)
                await native.startup()
                try:
                    native_result = await native.get_result(good.task_id)
                    assert native_result.return_value == 42
                    progress = TaskProgress(state="invoiced", meta=42)
                    await native.set_progress(good.task_id, progress)
                finally:
                    await native.shutdown()
                loaded_progress = await successful.get_progress()
                assert loaded_progress is not None
                assert loaded_progress.state == "invoiced"
                assert loaded_progress.meta == 42
                result = await successful.wait_result(timeout=2)
                assert result.raise_for_error().return_value == 42

                once = partial(
                    NATSObjectStoreResultBackend[object],
                    nats_url,
                    keep_results=False,
                    bucket_name=name,
                )
                async with open_results(once) as reader:
                    failed = reader.task(bad.task_id)
                    failure = await failed.wait_result(timeout=2)
                    assert failure.is_err
                    with pytest.raises(ValueError, match="Invalid invoice"):
                        failure.raise_for_error()
                    assert not await failed.is_ready()

                while await successful.is_ready():
                    await sleep(0.05)
            assert reopened.nats_client.is_closed
            assert config.bucket is None

    run(verify())


def test_nats_result_backend_closes_client_when_bucket_binding_fails(
    nats_url: str,
) -> None:
    async def verify() -> None:
        backend = NATSObjectStoreResultBackend[object](
            nats_url, bucket_name="invalid bucket"
        )
        async with timeout(5):
            with pytest.raises(InvalidBucketNameError):
                await backend.startup()
            assert backend.nats_client.is_closed
            await backend.shutdown()

    run(verify())
