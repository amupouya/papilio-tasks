import asyncio

from ._native import DONTWAIT, SUB, SUBSCRIBE, XPUB, Again, AsyncBroker
from ._native import ZeroMQBroker as _NativeBroker


class ZeroMQBroker(_NativeBroker):
    """Taskiq multipart PUB/SUB with subscription readiness and owned sockets."""

    _taskiq_started = False
    _closing = False

    async def startup(self) -> None:
        try:
            if self.is_worker_process:
                self.socket = self.context.socket(SUB)
                self.socket.setsockopt(SUBSCRIBE, b"")
                self.socket.linger = 0
            else:
                self.socket = self.context.socket(XPUB)
                self.socket.linger = 1000
                self.socket.bind(self.pub_host)
                self._subscription_lock = asyncio.Lock()
                self._subscribed = False
            self._taskiq_started = True
            await AsyncBroker.startup(self)
        except BaseException:
            await self.shutdown()
            raise

    async def wait_for_worker(self, *, timeout: float | None = 5) -> None:
        """Wait for a live worker's subscription to reach the publisher."""
        if self.is_worker_process or not self._taskiq_started or self._closing:
            raise ValueError("Worker readiness requires an active ZeroMQ publisher.")

        async with asyncio.timeout(timeout), self._subscription_lock:
            while True:
                try:
                    event = await self.socket.recv(flags=DONTWAIT)
                except Again:
                    if self._subscribed:
                        return
                    event = await self.socket.recv()
                if event == b"\x01":
                    self._subscribed = True
                elif event == b"\x00":
                    self._subscribed = False

    async def shutdown(self) -> None:
        if self._closing:
            return
        self._closing = True
        try:
            if self._taskiq_started:
                await AsyncBroker.shutdown(self)
        finally:
            if hasattr(self, "socket"):
                self.socket.close()
            # ZeroMQ finishes pending writes on its own I/O thread during linger.
            await asyncio.to_thread(self.context.term)
            self._taskiq_started = False
