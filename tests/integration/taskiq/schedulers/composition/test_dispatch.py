from asyncio import Queue, create_task, run, timeout
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import wraps
from inspect import unwrap
from unittest.mock import patch

import pytest
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.scheduler.run import is_cron_task_now, run_scheduler

from papilio_tasks.taskiq.brokers.memory import InMemoryBroker
from papilio_tasks.taskiq.schedulers.composition import (
    At,
    Cron,
    Interval,
    Scheduler,
    ScheduleRouter,
)


@dataclass
class Invoice:
    number: int


def test_native_scheduler_dispatches_module_and_label_schedules() -> None:
    async def verify() -> None:
        broker = InMemoryBroker(await_inplace=True)
        received: Queue[str] = Queue()

        @broker.task(
            task_name="ledger",
            schedule=[{"interval": 3600, "args": ["label"], "schedule_id": "native"}],
        )
        async def ledger(value: str, *, time: Invoice | None = None) -> None:
            if time is not None:
                received.put_nowait(f"{value}-{time.number}")
            else:
                received.put_nowait(value)

        billing, reports = ScheduleRouter(), ScheduleRouter()
        billing.add(ledger, Interval(1), "interval")
        # A task argument can use the same name as a native scheduling parameter.
        billing.add(
            ledger,
            At(datetime(2025, 1, 1), schedule_id="one"),
            "once",
            time=Invoice(41),
        )
        reports.add(ledger, Cron("* * * * *", offset="Asia/Tehran"), "cron")

        scheduler = Scheduler(broker, labels=True)
        scheduler.include_router(billing)
        scheduler.include_router(reports)
        source = scheduler.sources[0]
        await source.startup()
        records = await source.get_schedules()
        first_ids = [record.schedule_id for record in records]
        await source.shutdown()
        assert await source.get_schedules() == []
        await source.startup()
        assert [
            record.schedule_id for record in await source.get_schedules()
        ] == first_ids
        await source.shutdown()

        clock = datetime(2026, 1, 2, 6, 0, tzinfo=UTC)
        cron = records[2]
        assert cron.cron_offset == "Asia/Tehran"
        assert is_cron_task_now("30 9 * * *", clock, cron.cron_offset)
        assert not is_cron_task_now("30 9 * * *", clock, None)
        assert records[1].time == datetime(2025, 1, 1, tzinfo=UTC)

        runtime = create_task(
            run_scheduler(SchedulerArgs(scheduler, [], configure_logging=False))
        )
        counts: Counter[str] = Counter()
        try:
            async with timeout(8):
                while counts["interval"] < 2:
                    counts[await received.get()] += 1
            assert counts == {"label": 1, "interval": 2, "once-41": 1, "cron": 1}
            assert [record.schedule_id for record in await source.get_schedules()] == [
                first_ids[0],
                first_ids[2],
            ]
        finally:
            runtime.cancel()
            await runtime
        assert broker.is_scheduler_process
        assert await source.get_schedules() == []

    run(verify())


def test_router_composition_rejects_collisions_atomically() -> None:
    async def verify() -> None:
        broker = InMemoryBroker()
        handler = broker.task(task_name="report")(lambda: None)
        scheduler = Scheduler(broker)
        feature = ScheduleRouter()
        fixed_id = "reporting:daily"
        feature.add(handler, Cron("30 9 * * *", schedule_id=fixed_id))
        scheduler.include_router(feature)

        with pytest.raises(ValueError, match="already included"):
            scheduler.include_router(feature)

        conflicting = ScheduleRouter()
        conflicting.add(handler, Interval(timedelta(seconds=5)))
        conflicting.add(handler, Interval(5, schedule_id=fixed_id))
        with pytest.raises(ValueError, match="already declared"):
            scheduler.include_router(conflicting)

        missing = ScheduleRouter()
        missing.add(lambda: None, Interval(1))
        with pytest.raises(ValueError, match="exactly one registration"):
            scheduler.include_router(missing)

        source = scheduler.sources[0]
        await source.startup()
        try:
            with pytest.raises(RuntimeError, match="before starting"):
                scheduler.include_router(ScheduleRouter())
            assert [record.schedule_id for record in await source.get_schedules()] == [
                fixed_id
            ]
        finally:
            await source.shutdown()

    run(verify())


def test_scheduler_reuses_task_identity_and_detects_native_registry_changes() -> None:
    broker = InMemoryBroker()
    scheduler = Scheduler(broker)

    async def report() -> None:
        pass

    @wraps(report)
    async def stored_report() -> None:
        await report()

    broker.register_task(stored_report, task_name="report")

    def include_report() -> None:
        router = ScheduleRouter()
        router.add(report, Interval(300))
        scheduler.include_router(router)

    target = "papilio_tasks.taskiq.schedulers.composition._records.unwrap"
    with patch(target, wraps=unwrap) as resolve_original:
        include_report()
        include_report()
        resolve_original.assert_called_once_with(stored_report)

        broker.register_task(stored_report, task_name="second-report")
        with pytest.raises(ValueError, match="exactly one registration"):
            include_report()
        assert resolve_original.call_count == 2

        broker.local_task_registry.pop("second-report")
        include_report()
        assert resolve_original.call_count == 2
