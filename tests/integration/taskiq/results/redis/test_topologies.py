from asyncio import run, timeout
from uuid import uuid4

from taskiq import TaskiqResult
from taskiq.abc.result_backend import AsyncResultBackend

from papilio_tasks.taskiq.results.reader import open_results
from papilio_tasks.taskiq.results.redis import (
    RedisAsyncClusterResultBackend,
    RedisAsyncSentinelResultBackend,
)

from ..._redis_topologies import HOST, Cluster, Sentinel


async def _verify_read_once(
    writer: AsyncResultBackend[int], reader_backend: AsyncResultBackend[int]
) -> None:
    task_id = uuid4().hex
    async with timeout(10):
        try:
            await writer.startup()
            result = TaskiqResult(return_value=42, is_err=False, execution_time=0.1)
            await writer.set_result(task_id, result)
        finally:
            await writer.shutdown()

        async with open_results(lambda: reader_backend) as reader:
            handle = reader.task(task_id)
            assert (await handle.wait_result(timeout=3)).return_value == 42
            assert not await handle.is_ready()


def test_cluster_result_can_be_read_once(cluster: Cluster) -> None:
    prefix = f"papilio-results-{uuid4().hex}"
    writer = RedisAsyncClusterResultBackend[int](cluster.url, prefix_str=prefix)
    reader = RedisAsyncClusterResultBackend[int](
        cluster.url, prefix_str=prefix, keep_results=False
    )
    run(_verify_read_once(writer, reader))


def test_sentinel_result_can_be_read_once(sentinel: Sentinel) -> None:
    prefix = f"papilio-results-{uuid4().hex}"
    endpoints = [(HOST, sentinel.port)]
    writer = RedisAsyncSentinelResultBackend[int](
        endpoints, sentinel.name, prefix_str=prefix
    )
    reader = RedisAsyncSentinelResultBackend[int](
        endpoints, sentinel.name, prefix_str=prefix, keep_results=False
    )
    run(_verify_read_once(writer, reader))
