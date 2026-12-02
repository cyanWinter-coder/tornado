# Copyright 2015 The Tornado Authors
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

"""Asynchronous queues for coroutines. These classes are very similar
to those provided in the standard library's `asyncio package
<https://docs.python.org/3/library/asyncio-queue.html>`_.

.. warning::

   Unlike the standard library's `queue` module, the classes defined here
   are *not* thread-safe. To use these queues from another thread,
   use `.IOLoop.add_callback` to transfer control to the `.IOLoop` thread
   before calling any queue methods.

"""

from __future__ import annotations

import asyncio
import collections
import datetime
import heapq
import weakref
from collections.abc import Awaitable, Generator
from typing import Any, Generic, TypeVar

from tornado import ioloop
from tornado.concurrent import Future, future_set_result_unless_cancelled
from tornado.locks import Event

_T = TypeVar("_T")

__all__ = [
    "Queue",
    "PriorityQueue",
    "LifoQueue",
    "QueueFull",
    "QueueEmpty",
    "QueueClosed",
    "QueueShutDown",
]


class QueueEmpty(Exception):
    """Raised by `.Queue.get_nowait` when the queue has no items."""

    pass


class QueueFull(Exception):
    """Raised by `.Queue.put_nowait` when a queue is at its maximum size."""

    pass


class QueueClosed(Exception):
    """Raised when the queue has been closed.

    A closed queue accepts no new items. `.Queue.put` and `.Queue.put_nowait`
    raise `QueueClosed` immediately; the items that had already been accepted
    can still be retrieved with `.Queue.get` and `.Queue.get_nowait`, after
    which those methods raise `QueueClosed` too. An ``async for`` loop over
    the queue therefore ends normally once the queue has drained.

    Coroutines that are already waiting in `.Queue.get` or `.Queue.put` when
    `.Queue.close` is called are woken immediately and raise `QueueClosed`.

    .. versionadded:: 6.7
    """

    pass


# `asyncio.Queue` uses this name for the same condition.
QueueShutDown = QueueClosed


class _QueueGetter(Future[_T]):
    """A future returned by `.Queue.get`.

    If the task awaiting this future is cancelled after `.Queue.put_nowait`
    has already handed an item to it, the item is offered to the next waiting
    getter (or put back in the queue) instead of being lost.
    """

    def __init__(self, queue: Queue[_T]) -> None:
        super().__init__()
        # A weak reference avoids a reference cycle: the queue keeps pending
        # getters in ``_getters``.
        self.queue = weakref.ref(queue)

    def __await__(self) -> Generator[Any, None, _T]:
        try:
            return (yield from super().__await__())
        except asyncio.CancelledError:
            if self.done() and not self.cancelled():
                # Calling exception() also marks it as retrieved, avoiding
                # an "exception was never retrieved" warning if the queue was
                # closed just as this task was cancelled.
                if self.exception() is None:
                    queue = self.queue()
                    if queue is not None:
                        queue._put_cancelled(self.result())
            raise


def _set_timeout(
    future: Future[Any], timeout: None | float | datetime.timedelta
) -> None:
    if timeout is not None:

        def on_timeout() -> None:
            if not future.done():
                future.set_exception(TimeoutError())

        io_loop = ioloop.IOLoop.current()
        timeout_handle = io_loop.add_timeout(timeout, on_timeout)
        future.add_done_callback(lambda _: io_loop.remove_timeout(timeout_handle))


def _set_exception_unless_done(future: Future[Any], exc: BaseException) -> None:
    # A waiter may have timed out or been cancelled while it was queued; in
    # that case leave it alone instead of raising InvalidStateError (or
    # logging "Exception after Future was cancelled").
    if not future.done():
        future.set_exception(exc)


class _QueueIterator(Generic[_T]):
    def __init__(self, q: Queue[_T]) -> None:
        self.q = q

    async def __anext__(self) -> _T:
        try:
            return await self.q.get()
        except QueueClosed:
            # A drained, closed queue ends ``async for`` instead of raising,
            # so consumers stop cleanly during shutdown.
            raise StopAsyncIteration


class Queue(Generic[_T]):
    """Coordinate producer and consumer coroutines.

    If maxsize is 0 (the default) the queue size is unbounded.

    .. testcode::

        import asyncio
        from tornado.ioloop import IOLoop
        from tornado.queues import Queue

        q = Queue(maxsize=2)

        async def consumer():
            async for item in q:
                try:
                    print('Doing work on %s' % item)
                    await asyncio.sleep(0.01)
                finally:
                    q.task_done()

        async def producer():
            for item in range(5):
                await q.put(item)
                print('Put %s' % item)

        async def main():
            # Start consumer without waiting (since it never finishes).
            IOLoop.current().spawn_callback(consumer)
            await producer()     # Wait for producer to put all tasks.
            await q.join()       # Wait for consumer to finish all tasks.
            print('Done')

        asyncio.run(main())

    .. testoutput::

        Put 0
        Put 1
        Doing work on 0
        Put 2
        Doing work on 1
        Put 3
        Doing work on 2
        Put 4
        Doing work on 3
        Doing work on 4
        Done


    In versions of Python without native coroutines (before 3.5),
    ``consumer()`` could be written as::

        @gen.coroutine
        def consumer():
            while True:
                item = yield q.get()
                try:
                    print('Doing work on %s' % item)
                    yield gen.sleep(0.01)
                finally:
                    q.task_done()

    .. versionchanged:: 4.3
       Added ``async for`` support in Python 3.5.

    """

    # Exact type depends on subclass. Could be another generic
    # parameter and use protocols to be more precise here.
    _queue: Any = None

    def __init__(self, maxsize: int = 0) -> None:
        if maxsize is None:
            raise TypeError("maxsize can't be None")

        if maxsize < 0:
            raise ValueError("maxsize can't be negative")

        self._maxsize = maxsize
        self._init()
        self._getters: collections.deque[Future[_T]] = collections.deque([])
        self._putters: collections.deque[tuple[_T, Future[None]]] = collections.deque(
            []
        )
        self._unfinished_tasks = 0
        self._finished = Event()
        self._finished.set()
        self._closed = False
        self._closed_immediate = False

    @property
    def maxsize(self) -> int:
        """Number of items allowed in the queue."""
        return self._maxsize

    def qsize(self) -> int:
        """Number of items in the queue."""
        return len(self._queue)

    def empty(self) -> bool:
        return not self._queue

    def full(self) -> bool:
        if self.maxsize == 0:
            return False
        else:
            return self.qsize() >= self.maxsize

    def closed(self) -> bool:
        """Return ``True`` if `.close` has been called on this queue.

        .. versionadded:: 6.7
        """
        return self._closed

    def close(self, immediate: bool = False) -> None:
        """Close the queue: refuse new items and wake all waiters.

        Items that were accepted before this call are not discarded:
        consumers may keep calling `.get` and `.get_nowait` until the queue
        is empty, at which point those methods raise `QueueClosed`. Closing
        a queue is therefore safe during shutdown: no accepted task is lost.

        Any coroutines currently waiting in `.get` or `.put` are woken
        immediately and raise `QueueClosed`. The waiters in `.get` can only
        be waiting on an empty queue, so there is nothing left for them. An
        ``async for`` loop over the queue ends normally once it has drained.

        If ``immediate`` is true, the items still in the queue are discarded
        instead of being left for consumers, and the unfinished-task count is
        reduced accordingly so that `.join` can complete. By default,
        `.join` keeps waiting until every accepted item has been passed to
        `.task_done`.

        Closing an already-closed queue has no effect.

        .. versionadded:: 6.7
        """
        if self._closed:
            return
        self._closed = True
        self._closed_immediate = immediate

        if immediate:
            # Account for the discarded items so that join() can complete.
            while self._queue:
                self._get()
                if self._unfinished_tasks > 0:
                    self._unfinished_tasks -= 1
            if self._unfinished_tasks == 0:
                self._finished.set()

        # A putter's item was never accepted by the queue, so reject it
        # instead of enqueuing it during shutdown.
        putters, self._putters = self._putters, collections.deque([])
        for _, putter in putters:
            _set_exception_unless_done(putter, QueueClosed("queue is closed"))

        # No more items can arrive, so wake waiting consumers. (The queue is
        # empty whenever getters are waiting, so there is nothing to drain.)
        getters, self._getters = self._getters, collections.deque([])
        for getter in getters:
            _set_exception_unless_done(getter, QueueClosed("queue is closed"))

    def shutdown(self, immediate: bool = False) -> None:
        """Close the queue. Alias for `.close`.

        This matches the name of the standard library's
        `asyncio.Queue.shutdown`.

        .. versionadded:: 6.7
        """
        self.close(immediate)

    def put(
        self, item: _T, timeout: float | datetime.timedelta | None = None
    ) -> Future[None]:
        """Put an item into the queue, perhaps waiting until there is room.

        Returns a Future, which raises `TimeoutError` after a
        timeout.

        If the queue is closed, the returned Future raises `QueueClosed` and
        the item is not accepted.

        ``timeout`` may be a number denoting a time (on the same
        scale as `tornado.ioloop.IOLoop.time`, normally `time.time`), or a
        `datetime.timedelta` object for a deadline relative to the
        current time.

        .. versionchanged:: 6.6
           A ``timeout`` argument of zero will either return or raise immediately.
           Previously, zero was treated equivalent to ``None`` (wait forever).

        .. versionchanged:: 6.7
           Raises `QueueClosed` if the queue is closed, including when the
           queue is closed while the Future is waiting for room.
        """
        future: Future[None] = Future()
        try:
            self.put_nowait(item)
        except QueueFull:
            self._putters.append((item, future))
            _set_timeout(future, timeout)
        except QueueClosed as e:
            future.set_exception(e)
        else:
            future.set_result(None)
        return future

    def put_nowait(self, item: _T) -> None:
        """Put an item into the queue without blocking.

        If no free slot is immediately available, raise `QueueFull`.
        If the queue is closed, raise `QueueClosed`.
        """
        self._consume_expired()
        if self._closed:
            raise QueueClosed("queue is closed")
        if self._getters:
            assert self.empty(), "queue non-empty, why are getters waiting?"
            getter = self._getters.popleft()
            self.__put_internal(item)
            future_set_result_unless_cancelled(getter, self._get())
        elif self.full():
            raise QueueFull
        else:
            self.__put_internal(item)

    def get(self, timeout: float | datetime.timedelta | None = None) -> Awaitable[_T]:
        """Remove and return an item from the queue.

        Returns an awaitable which resolves once an item is available, or raises
        `TimeoutError` after a timeout.

        Items that were put before `.close` was called may still be retrieved;
        once a closed queue has drained, `.get` raises `QueueClosed`.

        ``timeout`` may be a number denoting a time (on the same
        scale as `tornado.ioloop.IOLoop.time`, normally `time.time`), or a
        `datetime.timedelta` object for a deadline relative to the
        current time.

        .. note::

           The ``timeout`` argument of this method differs from that
           of the standard library's `queue.Queue.get`. That method
           interprets numeric values as relative timeouts; this one
           interprets them as absolute deadlines and requires
           ``timedelta`` objects for relative timeouts (consistent
           with other timeouts in Tornado).

        .. versionchanged:: 6.6
           A ``timeout`` argument of zero will either return or raise immediately.
           Previously, zero was treated equivalent to ``None`` (wait forever).

        .. versionchanged:: 6.7
           Raises `QueueClosed` when the queue is closed and empty, and
           returns an item to the queue if the awaiting task is cancelled
           after the item was handed to it.
        """
        future: Future[_T] = _QueueGetter(self)
        try:
            future.set_result(self.get_nowait())
        except QueueClosed as e:
            future.set_exception(e)
        except QueueEmpty:
            self._getters.append(future)
            _set_timeout(future, timeout)
        return future

    def get_nowait(self) -> _T:
        """Remove and return an item from the queue without blocking.

        Return an item if one is immediately available, else raise
        `QueueEmpty`. If the queue is closed and empty, raise `QueueClosed`.
        """
        self._consume_expired()
        if self._putters:
            assert self.full(), "queue not full, why are putters waiting?"
            item, putter = self._putters.popleft()
            self.__put_internal(item)
            future_set_result_unless_cancelled(putter, None)
            return self._get()
        elif self.qsize():
            return self._get()
        elif self._closed:
            raise QueueClosed("queue is closed")
        else:
            raise QueueEmpty

    def task_done(self) -> None:
        """Indicate that a formerly enqueued task is complete.

        Used by queue consumers. For each `.get` used to fetch a task, a
        subsequent call to `.task_done` tells the queue that the processing
        on the task is complete.

        If a `.join` is blocking, it resumes when all items have been
        processed; that is, when every `.put` is matched by a `.task_done`.

        Raises `ValueError` if called more times than `.put`.
        """
        if self._unfinished_tasks <= 0:
            raise ValueError("task_done() called too many times")
        self._unfinished_tasks -= 1
        if self._unfinished_tasks == 0:
            self._finished.set()

    def join(
        self, timeout: float | datetime.timedelta | None = None
    ) -> Awaitable[None]:
        """Block until all items in the queue are processed.

        Returns an awaitable, which raises `TimeoutError` after a
        timeout.

        .. versionchanged:: 6.6
           A ``timeout`` argument of zero will either return or raise immediately.
           Previously, zero was treated equivalent to ``None`` (wait forever).
        """
        return self._finished.wait(timeout)

    def __aiter__(self) -> _QueueIterator[_T]:
        return _QueueIterator(self)

    # These three are overridable in subclasses.
    def _init(self) -> None:
        self._queue = collections.deque()

    def _get(self) -> _T:
        item: _T = self._queue.popleft()
        return item

    def _put(self, item: _T) -> None:
        self._queue.append(item)

    # End of the overridable methods.

    def __put_internal(self, item: _T) -> None:
        self._unfinished_tasks += 1
        self._finished.clear()
        self._put(item)

    def _put_cancelled(self, item: _T) -> None:
        # An item was handed to a getter whose task was cancelled before the
        # item could be returned to it. Offer the item to the next live
        # getter, or put it back in the queue (preserving subclass ordering).
        # It was counted as unfinished when it was first put, so don't count
        # it again.
        self._consume_expired()
        while self._getters:
            getter = self._getters.popleft()
            if getter.done():
                continue
            future_set_result_unless_cancelled(getter, item)
            if not getter.cancelled():
                return
        if self._closed_immediate:
            # close(immediate=True) asked for all remaining items to be
            # discarded, and this one was no longer in the queue when that
            # happened, so discard it too. Reduce the unfinished-task count
            # so that join() can complete.
            if self._unfinished_tasks > 0:
                self._unfinished_tasks -= 1
            if self._unfinished_tasks == 0:
                self._finished.set()
            return
        self._put(item)

    def _consume_expired(self) -> None:
        # Remove timed-out waiters.
        while self._putters and self._putters[0][1].done():
            self._putters.popleft()

        while self._getters and self._getters[0].done():
            self._getters.popleft()

    def __repr__(self) -> str:
        return f"<{type(self).__name__} at {hex(id(self))} {self._format()}>"

    def __str__(self) -> str:
        return f"<{type(self).__name__} {self._format()}>"

    def _format(self) -> str:
        result = f"maxsize={self.maxsize!r}"
        if getattr(self, "_queue", None):
            result += " queue=%r" % self._queue
        if self._getters:
            result += " getters[%s]" % len(self._getters)
        if self._putters:
            result += " putters[%s]" % len(self._putters)
        if self._unfinished_tasks:
            result += " tasks=%s" % self._unfinished_tasks
        return result


class PriorityQueue(Queue[_T]):
    """A `.Queue` that retrieves entries in priority order, lowest first.

    Entries are typically tuples like ``(priority number, data)``.

    .. testcode::

        import asyncio
        from tornado.queues import PriorityQueue

        async def main():
            q = PriorityQueue()
            q.put((1, 'medium-priority item'))
            q.put((0, 'high-priority item'))
            q.put((10, 'low-priority item'))

            print(await q.get())
            print(await q.get())
            print(await q.get())

        asyncio.run(main())

    .. testoutput::

        (0, 'high-priority item')
        (1, 'medium-priority item')
        (10, 'low-priority item')
    """

    def _init(self) -> None:
        self._queue = []

    def _put(self, item: _T) -> None:
        heapq.heappush(self._queue, item)

    def _get(self) -> _T:
        item: _T = heapq.heappop(self._queue)
        return item


class LifoQueue(Queue[_T]):
    """A `.Queue` that retrieves the most recently put items first.

    .. testcode::

        import asyncio
        from tornado.queues import LifoQueue

        async def main():
            q = LifoQueue()
            q.put(3)
            q.put(2)
            q.put(1)

            print(await q.get())
            print(await q.get())
            print(await q.get())

        asyncio.run(main())

    .. testoutput::

        1
        2
        3
    """

    def _init(self) -> None:
        self._queue = []

    def _put(self, item: _T) -> None:
        self._queue.append(item)

    def _get(self) -> _T:
        item: _T = self._queue.pop()
        return item
