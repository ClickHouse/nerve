"""A private event loop on its own thread, for one Antigravity SDK agent.

The SDK starts its ``localharness`` process with blocking calls on the event
loop that runs it: ``subprocess.Popen`` and a blocking read of the harness's
first reply at start, and ``process.wait(timeout=180)`` at teardown. On
Nerve's loop, one slow or hung harness would stop every session and the
gateway for that time. So each client runs its agent on a loop of its own,
and Nerve's loop only awaits futures of that loop.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import threading
from collections.abc import Coroutine
from typing import Any, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")

# How long :meth:`LoopThread.close` waits for the thread to end.
_JOIN_TIMEOUT_SECONDS = 5.0


class LoopThread:
    """An asyncio loop that runs forever on a daemon thread until closed."""

    def __init__(self, name: str):
        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self._thread.start()
        self._ready.wait()

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.call_soon(self._ready.set)
        try:
            self._loop.run_forever()
        finally:
            try:
                pending = [t for t in asyncio.all_tasks(self._loop) if not t.done()]
                for task in pending:
                    task.cancel()
                if pending:
                    self._loop.run_until_complete(
                        asyncio.gather(*pending, return_exceptions=True),
                    )
                self._loop.run_until_complete(self._loop.shutdown_asyncgens())
            except Exception as e:  # noqa: BLE001 - teardown must not raise
                logger.debug("antigravity loop teardown: %s", e)
            finally:
                self._loop.close()

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        return self._loop

    def is_alive(self) -> bool:
        return self._thread.is_alive() and not self._loop.is_closed()

    def submit(self, coro: Coroutine[Any, Any, T]) -> concurrent.futures.Future[T]:
        """Schedule *coro* on the private loop, from any thread."""
        return asyncio.run_coroutine_threadsafe(coro, self._loop)

    async def run(self, coro: Coroutine[Any, Any, T], timeout: float | None = None) -> T:
        """Await *coro* on the private loop, from another loop.

        A cancellation of the caller cancels *coro* too.
        """
        future = asyncio.wrap_future(self.submit(coro))
        if timeout is None:
            return await future
        return await asyncio.wait_for(future, timeout)

    async def close(self) -> None:
        """Stop the loop and wait (in a worker thread) for the thread to end."""
        if self._loop.is_closed():
            return
        try:
            self._loop.call_soon_threadsafe(self._loop.stop)
        except RuntimeError:
            return  # closed in between
        await asyncio.to_thread(self._thread.join, _JOIN_TIMEOUT_SECONDS)
        if self._thread.is_alive():
            logger.warning("antigravity loop thread %s did not stop in time", self._thread.name)


def call_in_loop(
    loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, T],
) -> "asyncio.Future[T]":
    """Run *coro* on *loop* (another thread's loop) and return a future of the
    current loop for its result."""
    return asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, loop))
