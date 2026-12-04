from asyncio import Event, create_task, run, sleep, timeout
from contextlib import AsyncExitStack, aclosing
from datetime import UTC, datetime, timedelta
from functools import partial
from os import environ
from typing import cast
from uuid import uuid4

import pytest
from nats.aio.client import Client
from nats.js import JetStreamContext
from nats.js.api import KeyValueConfig
from nats.js.errors import InvalidBucketNameError
from taskiq import BrokerMessage, Context, TaskiqDepends
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import run_scheduler
from taskiq.receiver import Receiver
from taskiq_nats.schedule_source import NATSKeyValueScheduleSource as NativeSource

from papilio_tasks.taskiq.brokers.nats import (
    NatsApp,
    NatsRouter,
    PullBasedJetStreamBroker,
)
from papilio_tasks.taskiq.schedulers import At, ScheduleConflictError, Scheduler
from papilio_tasks.taskiq.schedulers.sources.nats import NATSKeyValueScheduleSource

_CONTEXT = cast(Context, TaskiqDepends())


@pytest.fixture
def nats_url() -> str:
    url = environ.get("PAPILIO_TEST_NATS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_NATS_URL to run the NATS integration test.")
    return url


def test_nats_scheduler_dispatches_the_live_kv_revision(nats_url: str) -> None:
    name = f"papilio_{uuid4().hex}"
    subject = f"{name}.jobs.billing"
    factory = partial(PullBasedJetStreamBroker, nats_url, stream_name=name)
    app = NatsApp(subject=subject, broker_factory=factory)
    billing = NatsRouter()
    received: list[int] = []

    @billing.task
    async def invoice(value: int) -> None:
        received.append(value)

    app.include_router(billing)
    source = NATSKeyValueScheduleSource(nats_url, bucket_name=name)
    scheduler = Scheduler(app.worker(), sources=[source])

    async def verify() -> None:
        admin = Client()
        async with timeout(12), AsyncExitStack() as stack:
            stack.push_async_callback(admin.close)
            await admin.connect(nats_url)
            jetstream = JetStreamContext(admin)
            bucket = KeyValueConfig(bucket=name, history=3)
            await jetstream.create_key_value(config=bucket)  # pyright: ignore[reportUnknownMemberType]
            stack.push_async_callback(jetstream.delete_key_value, name)

            # Existing applications may write native records to a bucket with history.
            writer = NativeSource(nats_url, bucket_name=name)
            await writer.startup()
            try:
                due = datetime.now(UTC) - timedelta(seconds=1)
                trigger = At(due, schedule_id="invoice")
                await scheduler.schedule(writer, invoice, trigger, 41)
                await scheduler.schedule(writer, invoice, trigger, 42)
                cancelled = await scheduler.schedule(
                    writer, invoice, At(due, schedule_id="cancelled"), 99
                )
                await cancelled.unschedule()
                future = datetime.now(UTC) + timedelta(days=1)
                pending = await scheduler.schedule(
                    writer, invoice, At(future, schedule_id="future.invoice"), 50
                )
            finally:
                await writer.shutdown()
            assert writer.nats_client.is_closed

            await source.startup()
            try:
                records = await source.get_schedules()
                assert {record.schedule_id: record.args for record in records} == {
                    "invoice": [42],
                    "future.invoice": [50],
                }
                previous = next(
                    record for record in records if record.schedule_id == "invoice"
                )
                await scheduler.schedule(
                    source, invoice, At(future, schedule_id="invoice"), 43
                )
                await source.post_send(previous)
                replacement = await source.get_schedules()
                assert {record.schedule_id: record.args for record in replacement} == {
                    "invoice": [43],
                    "future.invoice": [50],
                }
                await scheduler.schedule(source, invoice, trigger, 42)
                await source.delete_schedule(pending.schedule_id)
            finally:
                await source.shutdown()

            worker = app.worker(subject=f"{name}.jobs.*")
            worker.is_worker_process = True
            await stack.enter_async_context(worker)
            stack.push_async_callback(jetstream.delete_stream, name)
            args = SchedulerArgs(scheduler, [], configure_logging=False)
            runtime = create_task(run_scheduler(args))
            try:
                receiver = Receiver(worker)
                async with aclosing(worker.listen()) as deliveries:
                    message = await anext(deliveries)
                    await receiver.callback(message, raise_err=True)
                assert received == [42]
                while await source.get_schedules():
                    await sleep(0.01)
                stream = await jetstream.stream_info(name)
                assert stream.state.consumer_count == 1
            finally:
                runtime.cancel()
                await runtime
            assert source.nats_client.is_closed
        assert worker.client.is_closed

    run(verify())


def test_nats_source_closes_its_client_when_bucket_binding_fails(nats_url: str) -> None:
    async def verify() -> None:
        source = NATSKeyValueScheduleSource(nats_url, bucket_name="invalid bucket")
        async with timeout(5):
            with pytest.raises(InvalidBucketNameError):
                await source.startup()
            assert source.nats_client.is_closed

    run(verify())


def test_nats_schedule_management_survives_reload_and_an_inflight_dispatch(
    nats_url: str,
) -> None:
    name = f"papilio_{uuid4().hex}"
    subject = f"{name}.jobs.billing"
    app_sending = Event()
    continue_send = Event()
    received: list[tuple[int, str]] = []

    class PausingBroker(PullBasedJetStreamBroker):
        async def kick(self, message: BrokerMessage) -> None:
            if self.is_scheduler_process and not app_sending.is_set():
                app_sending.set()
                await continue_send.wait()
            await super().kick(message)

    factory = partial(PausingBroker, nats_url, stream_name=name)
    app = NatsApp(subject=subject, broker_factory=factory)
    billing = NatsRouter()

    @billing.task
    async def invoice(value: int, context: Context = _CONTEXT) -> None:
        received.append((value, context.message.labels["schedule_id"]))

    app.include_router(billing)
    source = NATSKeyValueScheduleSource(nats_url, bucket_name=name)
    scheduler = Scheduler(app.worker(), sources=[source])

    async def verify() -> None:
        async with timeout(15), AsyncExitStack() as stack:
            original = NATSKeyValueScheduleSource(nats_url, bucket_name=name)
            await original.startup()
            try:
                due = At(datetime.now(UTC) - timedelta(seconds=1))
                job = await scheduler.schedule(original, invoice, due, 42)
                await job.pause()

                writer = NATSKeyValueScheduleSource(nats_url, bucket_name=name)
                await writer.startup()
                stack.push_async_callback(writer.shutdown)
                current = await scheduler.get_schedule(writer, job.schedule_id)
                assert current is not None
                assert current.status == "paused"
                assert current.trigger == due
                assert await writer.get_schedules() == []

                revised = At(datetime.now(UTC))
                await current.reschedule(revised)
                assert current.status == "paused"
                with pytest.raises(ScheduleConflictError):
                    await job.resume()
                with pytest.raises(ScheduleConflictError):
                    await job.unschedule()
                assert job.trigger == due

                cancelled = await scheduler.schedule(original, invoice, due, 99)
                await cancelled.pause()
                await cancelled.unschedule()
                removed = await scheduler.get_schedule(writer, cancelled.schedule_id)
                assert removed is None
            finally:
                await original.shutdown()

            loaded = await scheduler.get_schedule(writer, current.schedule_id)
            assert loaded is not None
            assert loaded.status == "paused"
            assert loaded.trigger == revised
            await loaded.resume()

            worker = app.worker(subject=f"{name}.jobs.*")
            worker.is_worker_process = True
            await stack.enter_async_context(worker)
            arguments = SchedulerArgs(
                scheduler, [], update_interval=1, configure_logging=False
            )
            runtime = create_task(run_scheduler(arguments))
            try:
                await app_sending.wait()
                next_run = At(datetime.now(UTC) + timedelta(seconds=2))
                await loaded.reschedule(next_run)
                continue_send.set()

                receiver = Receiver(worker, max_async_tasks=4)
                async with aclosing(worker.listen()) as deliveries:
                    for _ in range(2):
                        await receiver.callback(await anext(deliveries), raise_err=True)
                assert received == [(42, job.schedule_id), (42, job.schedule_id)]
                while await scheduler.get_schedule(writer, job.schedule_id) is not None:
                    await sleep(0.05)
                with pytest.raises(ScheduleConflictError):
                    await loaded.reschedule(next_run)
            finally:
                continue_send.set()
                runtime.cancel()
                await runtime

    run(verify())
