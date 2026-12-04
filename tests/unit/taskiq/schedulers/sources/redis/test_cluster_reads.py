from asyncio import run
from collections.abc import AsyncIterator
from unittest.mock import AsyncMock, patch

from taskiq import ScheduledTask

from papilio_tasks.taskiq.schedulers.sources.redis import RedisClusterScheduleSource


def test_cluster_scan_batches_reads_and_skips_concurrently_deleted_records() -> None:
    source = RedisClusterScheduleSource("redis://127.0.0.1:6379")
    schedule = ScheduledTask(
        task_name="billing:invoice",
        schedule_id="kept",
        labels={},
        args=[],
        kwargs={},
        cron="0 9 * * *",
    )
    payload = source.serializer.dumpb(schedule.model_dump(mode="json"))
    keys = [f"schedule:{number}".encode() for number in range(52)]
    requests: list[list[bytes]] = []

    async def scan(*, match: str, count: int) -> AsyncIterator[bytes]:
        assert match == "schedule:*"
        assert count == 50
        for key in keys:
            yield key

    async def read(batch: list[bytes]) -> list[bytes | None]:
        requests.append(batch.copy())
        return [payload if key == keys[-1] else None for key in batch]

    with (
        patch.object(source.redis, "scan_iter", new=scan),
        patch.object(source.redis, "mget_nonatomic", new=AsyncMock(side_effect=read)),
    ):
        (record,) = run(source.get_schedules())
        assert record.model_dump() == schedule.model_dump()
    assert requests == [keys[:50], keys[50:]]
