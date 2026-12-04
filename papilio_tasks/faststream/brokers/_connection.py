from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Protocol, TypeVar

_Client = TypeVar("_Client")
_Client_co = TypeVar("_Client_co", covariant=True)


class Connection(Protocol[_Client_co]):
    async def connect(self) -> _Client_co: ...

    async def stop(self) -> None: ...


@asynccontextmanager
async def connected(broker: Connection[_Client]) -> AsyncGenerator[_Client]:
    async with AsyncExitStack() as stack:
        stack.push_async_callback(broker.stop)
        client = await broker.connect()
        yield client
