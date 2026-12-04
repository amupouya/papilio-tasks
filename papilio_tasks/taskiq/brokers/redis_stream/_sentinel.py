from asyncio import gather

from ._native import NativeSentinelBroker


class RedisStreamSentinelBroker(NativeSentinelBroker):
    """Close the native broker and its Sentinel discovery clients."""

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
