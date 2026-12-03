from asyncio import gather

from ._native import BaseSentinelBroker
from ._native import ListQueueSentinelBroker as _NativeListQueueSentinelBroker
from ._native import PubSubSentinelBroker as _NativePubSubSentinelBroker
from ._native import RedisStreamSentinelBroker as _NativeRedisStreamSentinelBroker


class _SentinelLifecycle(BaseSentinelBroker):
    async def shutdown(self) -> None:
        """Close Taskiq resources and the configured Sentinel discovery clients."""
        try:
            await super().shutdown()
        finally:
            results = await gather(
                *(client.aclose() for client in self.sentinel.sentinels),
                return_exceptions=True,
            )
            for result in results:
                if isinstance(result, BaseException):
                    raise result


class ListQueueSentinelBroker(_SentinelLifecycle, _NativeListQueueSentinelBroker):
    """Taskiq's Sentinel list broker with discovery client cleanup."""


class PubSubSentinelBroker(_SentinelLifecycle, _NativePubSubSentinelBroker):
    """Taskiq's Sentinel Pub/Sub broker with discovery client cleanup."""


class RedisStreamSentinelBroker(_SentinelLifecycle, _NativeRedisStreamSentinelBroker):
    """Taskiq's Sentinel Streams broker with discovery client cleanup."""
