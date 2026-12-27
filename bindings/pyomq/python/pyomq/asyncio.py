"""Async (asyncio) facade for pyomq.

Use::

    import pyomq
    import pyomq.asyncio as zmq_async

    ctx = zmq_async.Context()
    sock = ctx.socket(pyomq.PUSH)
    sock.connect("tcp://127.0.0.1:5555")
    await sock.send(b"hello")
    sock.close()

A canceled receive takes no message, and a canceled send sends none. A timeout
by ``asyncio.wait_for()`` or ``asyncio.timeout()`` around the call is a
cancellation too.
"""

from __future__ import annotations

import asyncio
import errno as _errno
import json
import os
import pickle
import sys
import threading
import time
import types
from collections.abc import Callable, Generator, Iterable
from concurrent.futures import ThreadPoolExecutor
from contextvars import Context as ContextVars
from functools import partial
from typing import Any, Final, Literal, Self, cast, overload

from . import (
    _TYPE_NAMES,
    NOBLOCK,
    POLLIN,
    RCVTIMEO,
    SNDMORE,
    SNDTIMEO,
    Frame,
    Identity,
    MessageTracker,
    _BaseSocket,
    _copy_received,
    _deadline,
    _native,
    _PollerBase,
    _recv_target,
    _retry_after_wake,
    _wait_readable,
    error,
)
from . import Context as _SyncContext
from ._typing import FutureResult, Sendable

_WAKEUP_MODE_NONE = 0
_WAKEUP_MODE_ASYNC = 1
_WAKEUP_MODE_SYNC = 2


def _resolved_future(result: Any) -> FutureResult[Any]:
    loop = asyncio._get_running_loop()
    if loop is None:
        # As in ``loop.run_until_complete(sock.recv())``.
        return _DoneFuture(result)
    fut: asyncio.Future[Any] = loop.create_future()
    fut.set_result(None if result is _SEND_DONE else result)
    return fut


_EAGAIN: Final[int] = _errno.EAGAIN
_EFSM: Final[int] = 156384763
_MISSING: Final[object] = object()


def _wait_for_turn[T](try_fn: Callable[[], T | None]) -> Callable[[], T | None]:
    """For a receive that waits already. It goes on when another one of the same
    REQ or REP takes the message. A new receive fails then."""

    def try_in_turn() -> T | None:
        try:
            return try_fn()
        except _native.ZMQError as e:
            if e.errno == _EFSM:
                return None
            raise

    return try_in_turn


class _DoneFuture:
    """What is done at once, mostly a send. The one without a tracker is shared.

    asyncio takes it as a future. It would wrap it in a task otherwise, and a
    task that is canceled before it runs tells that nothing was sent.
    """

    __slots__ = ("_value",)

    def __init__(self, value: Any = None) -> None:
        self._value = value

    @property
    def _asyncio_future_blocking(self) -> bool | None:
        # Futures belong to a loop. Before one runs, a task has to wrap this.
        return None if asyncio._get_running_loop() is None else False

    def __await__(self) -> Generator[Any, None, Any]:
        return self._value
        yield  # makes this a generator

    def result(self) -> Any:
        return self._value

    def done(self) -> bool:
        return True

    def cancel(self, msg: Any = None) -> bool:
        return False

    def cancelled(self) -> bool:
        return False

    def exception(self) -> None:
        return None

    def get_loop(self) -> asyncio.AbstractEventLoop:
        return asyncio.get_running_loop()

    def add_done_callback(
        self, fn: Callable[[Any], object], *, context: ContextVars | None = None
    ) -> None:
        self.get_loop().call_soon(fn, self, context=context)

    def remove_done_callback(self, fn: Callable[[Any], object]) -> int:
        return 0


_SEND_DONE: Final[_DoneFuture] = _DoneFuture()


class _Waits:
    """Tasks that wait for one direction of a socket, oldest first.

    A wake only tells the oldest one to look. It takes a message, or sends its
    own, when it runs, so a cancellation before that takes nothing. A task that
    finds nothing waits on in its place: there is nothing for the others
    either. After it, the next one looks, because a single wake can stand for
    several messages or free slots.
    """

    __slots__ = ("_disarm", "_wakes")

    def __init__(self, disarm: Callable[[], None] | None = None) -> None:
        # Per loop: a wake has to come from the thread of its loop.
        self._wakes: dict[
            asyncio.AbstractEventLoop, dict[object, asyncio.Future[None]]
        ] = {}
        # Called when no task waits any more.
        self._disarm = disarm

    def wake(self, loop: asyncio.AbstractEventLoop) -> None:
        wakes = self._wakes.get(loop)
        if wakes:
            oldest = next(iter(wakes.values()))
            if not oldest.done():
                oldest.set_result(None)

    def wake_one(self, loop: asyncio.AbstractEventLoop, waiter: object) -> None:
        wake = self._wakes.get(loop, {}).get(waiter)
        if wake is not None and not wake.done():
            wake.set_result(None)

    def wait(
        self, loop: asyncio.AbstractEventLoop, waiter: object
    ) -> Generator[Any, None, None]:
        wake: asyncio.Future[None] = loop.create_future()
        self._wakes.setdefault(loop, {})[waiter] = wake
        yield from wake.__await__()

    def leave(self, loop: asyncio.AbstractEventLoop, waiter: object) -> None:
        wakes = self._wakes.get(loop, {})
        wakes.pop(waiter, None)
        if wakes:
            if not loop.is_closed():
                self.wake(loop)
            return
        self._wakes.pop(loop, None)
        if self._disarm is not None:
            self._disarm()


class _FdWaits(_Waits):
    """Watches the readiness descriptor of a Unix socket once per event loop.

    It goes on when the last task leaves, because the next one mostly comes
    soon. A wake that finds no task ends it, and so does the one of a close.
    ``more`` is the one of ``_retry_after_wake()``.
    """

    __slots__ = ("_fds", "more", "open_fd")

    def __init__(
        self, open_fd: Callable[[], int], more: Callable[[], bool] | None = None
    ) -> None:
        super().__init__()
        self.open_fd = open_fd
        self.more = more
        self._fds: dict[asyncio.AbstractEventLoop, int] = {}

    def __del__(self) -> None:
        for fd in self._fds.values():
            os.close(fd)

    def watch(self, loop: asyncio.AbstractEventLoop) -> int:
        """The descriptor. Look for a message after this and before the wait."""
        fd = self._fds.get(loop)
        if fd is None:
            closed = [other for other in tuple(self._fds) if other.is_closed()]
            for other in closed:
                # The loop of another thread may do the same now.
                if (stale := self._fds.pop(other, None)) is not None:
                    os.close(stale)
            fd = self.open_fd()
            try:
                loop.add_reader(fd, self._on_readable, loop)
            except BaseException:
                os.close(fd)
                raise
            self._fds[loop] = fd
        return fd

    def leave(self, loop: asyncio.AbstractEventLoop, waiter: object) -> None:
        # The descriptor stays readable for the others while there is something.
        wakes = self._wakes.get(loop, {})
        wakes.pop(waiter, None)
        if not wakes:
            self._wakes.pop(loop, None)

    def _on_readable(self, loop: asyncio.AbstractEventLoop) -> None:
        fd = self._fds.get(loop)
        # asyncio reports a wake again before the task has run that it was for.
        if fd is None or not _wait_readable(fd, 0):
            return
        if loop in self._wakes:
            self.wake(loop)
            return
        loop.remove_reader(fd)
        os.close(self._fds.pop(loop))


class _Watch:
    """The done callbacks of a ``_RecvFuture``, and the task that waits for them."""

    __slots__ = ("calls", "loop", "task")

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.calls: list[tuple[Callable[[Any], object], ContextVars | None]] = []
        self.task: asyncio.Task[None] | None = None

    def end(self) -> None:
        # The task may be the caller, and then it ends by itself.
        if self.task is not None and self.task is not asyncio.current_task(self.loop):
            self.task.cancel()


class _RecvFuture[T]:
    """Supports both ``await fut`` (event-loop) and ``fut.result()`` (blocking).

    Takes a message, or sends its own, only when asked: by the task that
    awaits it, by ``done()``, by ``result()``, or while it has done callbacks,
    as in ``asyncio.wait()``. Raises ``Again`` once the ``deadline`` is over.
    """

    __slots__ = (
        "_awaited",
        "_cleanup",
        "_deadline",
        "_exception",
        "_result",
        "_try_fn",
        "_waits",
        "_watch",
    )

    _awaited: asyncio.AbstractEventLoop | None
    _watch: _Watch | None
    _try_fn: Callable[[], Any]
    _waits: Any
    _deadline: float | None
    _result: Any
    _exception: BaseException | None

    def __init__(
        self,
        try_fn: Callable[[], Any],
        waits: _Waits,
        deadline: float | None = None,
        cleanup: Callable[[], None] | None = None,
    ) -> None:
        self._try_fn = try_fn
        self._waits = waits
        self._deadline = deadline
        self._result = _MISSING
        self._exception = None
        self._cleanup = cleanup
        self._awaited = None
        self._watch = None

    def _finish(self) -> None:
        if self._cleanup is not None:
            cleanup, self._cleanup = self._cleanup, None
            cleanup()
        # Whoever got the result, the others wait for it too.
        if self._awaited is not None:
            loop, self._awaited = self._awaited, None
            self._waits.wake_one(loop, self)
        if self._watch is not None:
            watch, self._watch = self._watch, None
            for fn, context in watch.calls:
                watch.loop.call_soon(fn, self, context=context)
            watch.end()

    def __del__(self) -> None:
        self._finish()

    def _settled(self) -> bool:
        return self._result is not _MISSING or self._exception is not None

    def done(self) -> bool:
        if self._result is not _MISSING or self._exception is not None:
            return True
        try:
            r = self._try_fn()
        except Exception as e:
            native = isinstance(e, _native.ZMQError)
            self._exception = error.from_native(e) if native else e
            self._finish()
            return True
        if r is not None:
            self._result = r
            self._finish()
            return True
        if self._deadline is not None and time.monotonic() >= self._deadline:
            self._exception = error.from_native(_native.ZMQError(_EAGAIN))
            self._finish()
            return True
        return False

    def _done_or_none(self) -> Literal[True] | None:
        return True if self.done() else None

    def _outcome(self) -> T:
        if self._exception is not None:
            raise self._exception
        return cast(T, None if self._result is _SEND_DONE else self._result)

    def result(self) -> T:
        if not self.done():
            fd = self._waits.open_fd()
            try:
                # A wake may have come before the descriptor was armed.
                found = self.done()
                while not found:
                    left = None
                    if self._deadline is not None:
                        left = max(self._deadline - time.monotonic(), 0)
                    _wait_readable(fd, left)
                    found = _retry_after_wake(fd, self._done_or_none, self._waits.more)
            finally:
                os.close(fd)
                self._finish()
        return self._outcome()

    def __await__(self) -> Generator[Any, None, T]:
        if not self.done():
            if self._awaited is not None:
                raise RuntimeError("another task awaits this already")
            loop = asyncio.get_running_loop()
            timer = self._start_timer(loop, self)
            self._awaited = loop
            try:
                yield from self._wait(loop, self)
            except BaseException as exc:
                self._exception = exc
                self._awaited = None
                self._finish()
                raise
            finally:
                if timer is not None:
                    timer.cancel()
                self._waits.leave(loop, self)
        return self._outcome()

    def _start_timer(
        self, loop: asyncio.AbstractEventLoop, waiter: object
    ) -> asyncio.TimerHandle | None:
        if self._deadline is None:
            return None
        left = max(self._deadline - time.monotonic(), 0)
        return loop.call_later(left, self._expire, loop, waiter)

    def _expire(self, loop: asyncio.AbstractEventLoop, waiter: object) -> None:
        # The clock of the loop can be ahead.
        self._deadline = 0.0
        self._waits.wake_one(loop, waiter)

    def _wait(
        self, loop: asyncio.AbstractEventLoop, waiter: object
    ) -> Generator[Any, None, None]:
        fd = self._waits.watch(loop)
        # A wake may have come before the descriptor was armed.
        found = self.done()
        while not found:
            yield from self._waits.wait(loop, waiter)
            found = _retry_after_wake(fd, self._done_or_none, self._waits.more)

    # ``asyncio.wait()`` needs the rest. It does not await what it is given.

    def add_done_callback(
        self, fn: Callable[[Any], object], *, context: ContextVars | None = None
    ) -> None:
        loop = asyncio.get_running_loop()
        if self._settled():
            loop.call_soon(fn, self, context=context)
            return
        if self._watch is not None:
            self._watch.calls.append((fn, context))
            return
        watch = self._watch = _Watch(loop)
        watch.calls.append((fn, context))
        # An eager task may be done at once.
        watch.task = loop.create_task(self._watch_until_done(loop, watch))

    def remove_done_callback(self, fn: Callable[[Any], object]) -> int:
        watch = self._watch
        if watch is None:
            return 0
        calls = [call for call in watch.calls if call[0] != fn]
        removed = len(watch.calls) - len(calls)
        watch.calls = calls
        if not calls:
            # Nobody would get the message any more.
            self._watch = None
            watch.end()
        return removed

    async def _watch_until_done(
        self, loop: asyncio.AbstractEventLoop, watch: _Watch
    ) -> None:
        if self.done():
            return
        timer = self._start_timer(loop, watch)
        try:
            await types.coroutine(self._wait)(loop, watch)
        except BaseException as e:
            if self._watch is watch:
                self._exception = e
                self._finish()
            if not isinstance(e, Exception):
                raise
        finally:
            if timer is not None:
                timer.cancel()
            self._waits.leave(loop, watch)

    def cancel(self, msg: Any = None) -> bool:
        if self._settled():
            return False
        self._exception = asyncio.CancelledError(*(() if msg is None else (msg,)))
        self._finish()
        return True

    def cancelled(self) -> bool:
        return isinstance(self._exception, asyncio.CancelledError)

    def exception(self) -> BaseException | None:
        if not self.done():
            raise asyncio.InvalidStateError("Exception is not set.")
        if isinstance(self._exception, asyncio.CancelledError):
            raise self._exception
        return self._exception


class _WindowsFuture[T](_RecvFuture[T]):
    """The same without a descriptor: native wakes go to ``_Waits`` directly."""

    __slots__ = ("_arm",)

    def __init__(
        self,
        try_fn: Callable[[], Any],
        waits: _Waits,
        arm: Callable[[], None],
        deadline: float | None = None,
        cleanup: Callable[[], None] | None = None,
    ) -> None:
        super().__init__(try_fn, waits, deadline, cleanup)
        self._arm = arm

    def result(self) -> T:
        if not self.done():
            raise asyncio.InvalidStateError("Result is not set.")
        return self._outcome()

    def _wait(
        self, loop: asyncio.AbstractEventLoop, waiter: object
    ) -> Generator[Any, None, None]:
        self._arm()
        while not self.done():
            yield from self._waits.wait(loop, waiter)


class Socket(_BaseSocket[_native.AsyncSocket, "Context"]):
    """Async ZMQ socket wrapper."""

    _closed: bool
    _loop: asyncio.AbstractEventLoop | None
    _polls: set[_native.PollCancel]
    _recv_waits: _Waits
    _send_waits: _Waits
    _recv_wakeup_event: threading.Event
    _send_wakeup_event: threading.Event
    _wakeup_registered: bool

    def _init_socket_state(self, _sock: _native.AsyncSocket, _context: Context) -> None:
        self._sock = _sock
        self._context = _context
        self._closed = False
        self._last_endpoint = b""
        self._polls = set()
        if sys.platform == "win32":
            self._loop = None
            clear = _sock._clear_wakeup_modes
            self._recv_waits = _Waits(partial(clear, recv_mode=_WAKEUP_MODE_ASYNC))
            self._send_waits = _Waits(partial(clear, send_mode=_WAKEUP_MODE_ASYNC))
            self._recv_wakeup_event = threading.Event()
            self._send_wakeup_event = threading.Event()
            self._wakeup_registered = False
        else:
            self._recv_waits = _FdWaits(_sock._recv_fd, _sock._recv_left)
            self._send_waits = _FdWaits(_sock._send_fd)

    def __init__(self, _sock: _native.AsyncSocket, _context: Context) -> None:
        self._init_socket_state(_sock, _context)

    def __repr__(self) -> str:
        st = _TYPE_NAMES.get(self.socket_type, str(self.socket_type))
        return f"<pyomq.asyncio.Socket(pyomq.{st}) at {id(self):#x}>"

    def close(self, linger: int | None = None) -> None:
        super().close(linger)
        for poll in tuple(self._polls):
            poll.cancel()
        if sys.platform == "win32" and self._loop is not None:
            # The tasks look again and find the socket closed.
            self._recv_waits.wake(self._loop)
            self._send_waits.wake(self._loop)

    def send(
        self,
        data: Sendable,
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
        routing_id: int | None = None,
        group: str | None = None,
    ) -> FutureResult[MessageTracker | None]:
        try:
            if group is not None:
                if routing_id is not None:
                    raise ValueError("routing_id and group are mutually exclusive")
                result = self._sock._send_with_group(data, group, flags, copy, track)
            elif routing_id is not None:
                result = self._sock._send_with_routing(
                    data, routing_id, flags, copy, track
                )
            else:
                if flags & SNDMORE and flags & NOBLOCK:
                    self._sock._admit_first_frame(flags)
                result = self._sock.send(data, flags, copy, track)
        except _native.ZMQError as e:
            pending = getattr(e, "_pending_send", None)
            if pending is not None:
                # The frames before the final one stay for a retry of that.
                staged = group is None and routing_id is None
                return self._send_with_backpressure(pending, flags, staged)
            raise error.from_native(e) from None
        return _SEND_DONE if result is None else _DoneFuture(result)

    @overload
    def recv(
        self, flags: int = 0, copy: Literal[True] = True, track: bool = False
    ) -> FutureResult[bytes]: ...

    @overload
    def recv(
        self, flags: int = 0, *, copy: Literal[False], track: bool = False
    ) -> FutureResult[Frame]: ...

    @overload
    def recv(
        self, flags: int, copy: Literal[False], track: bool = False
    ) -> FutureResult[Frame]: ...

    @overload
    def recv(
        self, flags: int = 0, copy: bool = True, track: bool = False
    ) -> FutureResult[bytes | Frame]: ...

    def recv(self, flags=0, copy=True, track=False):
        if copy:
            return self._add_recv_event(self._sock._try_recv, flags)
        if not track:
            return self._add_recv_event(self._sock._try_recv_frame, flags)
        return self._add_recv_event(self._try_recv_tracked_frame, flags)

    def _try_recv_tracked_frame(self) -> Frame | None:
        # Keep tracking outside recv(): even an unused closure makes Python
        # allocate a cell for self on every untracked fast-path receive.
        result = self._sock._try_recv_frame()
        if result is not None:
            result._track_received()
        return result

    @overload
    def recv_from(
        self, flags: int = 0, copy: Literal[True] = True
    ) -> FutureResult[tuple[Identity, list[bytes]]]: ...

    @overload
    def recv_from(
        self, flags: int = 0, *, copy: Literal[False]
    ) -> FutureResult[tuple[Identity, list[Frame]]]: ...

    @overload
    def recv_from(
        self, flags: int, copy: Literal[False]
    ) -> FutureResult[tuple[Identity, list[Frame]]]: ...

    @overload
    def recv_from(
        self, flags: int = 0, copy: bool = True
    ) -> FutureResult[tuple[Identity, list[bytes] | list[Frame]]]: ...

    def recv_from(self, flags=0, copy=True):
        """Receive (Identity, body frames) on ROUTER/PEER with the original peer snapshot."""

        return self._add_recv_event(partial(self._sock._try_recv_from, copy), flags)

    def send_to(
        self,
        identity: Identity,
        parts: Iterable[Sendable],
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
    ) -> FutureResult[MessageTracker | None]:
        """Send body frames to the identity's route, possibly a replacement peer."""
        return self.send_multipart([bytes(identity), *parts], flags, copy, track)

    def send_multipart(
        self,
        msg_parts: Iterable[Sendable],
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
        routing_id: int | None = None,
        group: str | None = None,
    ) -> FutureResult[MessageTracker | None]:
        try:
            if group is not None:
                if routing_id is not None:
                    raise ValueError("routing_id and group are mutually exclusive")
                result = self._sock._send_multipart_with_group(
                    msg_parts, group, flags, copy, track
                )
            elif routing_id is not None:
                result = self._sock._send_multipart_with_routing(
                    msg_parts, routing_id, flags, copy, track
                )
            else:
                result = self._sock.send_multipart(msg_parts, flags, copy, track)
        except _native.ZMQError as e:
            if e.errno == _EAGAIN:
                return self._send_with_backpressure(e._pending_send, flags)
            raise error.from_native(e) from None
        return _SEND_DONE if result is None else _DoneFuture(result)

    @overload
    def recv_multipart(
        self, flags: int = 0, copy: Literal[True] = True, track: bool = False
    ) -> FutureResult[list[bytes]]: ...

    @overload
    def recv_multipart(
        self, flags: int = 0, *, copy: Literal[False], track: bool = False
    ) -> FutureResult[list[Frame]]: ...

    @overload
    def recv_multipart(
        self, flags: int, copy: Literal[False], track: bool = False
    ) -> FutureResult[list[Frame]]: ...

    @overload
    def recv_multipart(
        self, flags: int = 0, copy: bool = True, track: bool = False
    ) -> FutureResult[list[bytes] | list[Frame]]: ...

    def recv_multipart(self, flags=0, copy=True, track=False):
        if copy:
            return self._add_recv_event(self._sock._try_recv_multipart, flags)
        if not track:
            return self._add_recv_event(self._sock._try_recv_multipart_frames, flags)
        return self._add_recv_event(self._try_recv_tracked_frames, flags)

    def _try_recv_tracked_frames(self) -> list[Frame] | None:
        result = self._sock._try_recv_multipart_frames()
        if result is not None:
            for frame in result:
                frame._track_received()
        return result

    async def recv_into(
        self, buffer: Any, /, *, nbytes: int = 0, flags: int = 0
    ) -> int:
        target = _recv_target(buffer, nbytes)
        return _copy_received(await self.recv(flags, copy=False), target)

    if sys.platform == "win32":

        def _register_wakeup_hooks(self) -> None:
            if not self._wakeup_registered:
                self._sock._set_wakeup_hooks(
                    recv_async=self._schedule_recv_drain,
                    recv_event=self._recv_wakeup_event,
                    send_async=self._schedule_send_drain,
                    send_event=self._send_wakeup_event,
                )
                self._wakeup_registered = True

        def _set_wakeup_modes(
            self,
            *,
            recv_mode: int | None = None,
            send_mode: int | None = None,
        ) -> None:
            self._sock._set_wakeup_modes(recv_mode=recv_mode, send_mode=send_mode)

        def _clear_wakeup_modes(
            self,
            *,
            recv_mode: int | None = None,
            send_mode: int | None = None,
        ) -> None:
            self._sock._clear_wakeup_modes(recv_mode=recv_mode, send_mode=send_mode)

        def _schedule_recv_drain(self) -> None:
            loop = self._loop
            if loop is None or loop.is_closed():
                self._clear_wakeup_modes(recv_mode=_WAKEUP_MODE_ASYNC)
                self._sock._mark_recv_drain_complete()
                return
            try:
                loop.call_soon_threadsafe(self._drain_recv_waiters)
            except RuntimeError:
                # The loop closed after the check. No drain was queued, so
                # release the native callback claim here.
                self._clear_wakeup_modes(recv_mode=_WAKEUP_MODE_ASYNC)
                self._sock._mark_recv_drain_complete()

        def _schedule_send_drain(self) -> None:
            loop = self._loop
            if loop is None or loop.is_closed():
                self._clear_wakeup_modes(send_mode=_WAKEUP_MODE_ASYNC)
                self._sock._mark_send_drain_complete()
                return
            try:
                loop.call_soon_threadsafe(self._drain_send_waiters)
            except RuntimeError:
                self._clear_wakeup_modes(send_mode=_WAKEUP_MODE_ASYNC)
                self._sock._mark_send_drain_complete()

        def _drain_recv_waiters(self) -> None:
            # The tasks look only after this, so they see all that came before.
            self._sock._mark_recv_drain_complete()
            if self._loop is not None:
                self._recv_waits.wake(self._loop)

        def _drain_send_waiters(self) -> None:
            self._sock._mark_send_drain_complete()
            if self._loop is not None:
                self._send_waits.wake(self._loop)

        def _claim_loop(self) -> None:
            """Native wakes go to the first event loop that waits."""
            loop = asyncio.get_running_loop()
            if self._loop is None:
                self._loop = loop
            elif self._loop is not loop:
                raise RuntimeError(
                    "pyomq asyncio socket is bound to a different event loop"
                )

        def _add_recv_event(
            self, try_fn: Callable[[], Any], flags: int
        ) -> FutureResult[Any]:
            wait_for_turn = _wait_for_turn(try_fn)

            def safe_try() -> Any:
                try:
                    return wait_for_turn()
                except _native.ZMQError as e:
                    raise error.from_native(e) from None

            self._claim_loop()
            try:
                result = try_fn()
            except _native.ZMQError as e:
                raise error.from_native(e) from None
            if result is not None:
                return _resolved_future(result)
            self._register_wakeup_hooks()
            future = _WindowsFuture(
                safe_try,
                self._recv_waits,
                lambda: self._set_wakeup_modes(recv_mode=_WAKEUP_MODE_ASYNC),
                _deadline(flags, self._sock.getsockopt(RCVTIMEO)),
            )
            if flags & NOBLOCK:
                future.done()
            return future

        def _send_with_backpressure(
            self, pending: _native.PendingSend, flags: int, restage: bool = False
        ) -> FutureResult[MessageTracker | None]:
            def try_send():
                try:
                    result = pending.retry()
                    return _SEND_DONE if result is None else result
                except _native.ZMQError as e:
                    if e.errno == _EAGAIN:
                        return None
                    raise error.from_native(e) from None

            self._claim_loop()
            self._register_wakeup_hooks()
            future = _WindowsFuture(
                try_send,
                self._send_waits,
                lambda: self._set_wakeup_modes(send_mode=_WAKEUP_MODE_ASYNC),
                _deadline(flags, self._sock.getsockopt(SNDTIMEO)),
                partial(pending.cancel, restage),
            )
            if flags & NOBLOCK:
                future.done()
            return future

    else:

        def _add_recv_event(
            self, try_fn: Callable[[], Any], flags: int
        ) -> FutureResult[Any]:
            # Fast path: message already available, no event loop needed.
            try:
                result = try_fn()
            except _native.ZMQError as e:
                raise error.from_native(e) from None
            if result is not None:
                return _resolved_future(result)

            deadline = _deadline(flags, self._sock.getsockopt(RCVTIMEO))
            waits = _wait_for_turn(try_fn)
            future = _RecvFuture(waits, self._recv_waits, deadline)
            if flags & NOBLOCK:
                future.done()
            return future

        def _send_with_backpressure(
            self, pending: _native.PendingSend, flags: int, restage: bool = False
        ) -> _RecvFuture[MessageTracker | None]:
            def try_send():
                try:
                    result = pending.retry()
                    return _SEND_DONE if result is None else result
                except _native.ZMQError as e:
                    if e.errno == _EAGAIN:
                        return None
                    raise error.from_native(e) from None

            deadline = _deadline(flags, self._sock.getsockopt(SNDTIMEO))
            cancel = partial(pending.cancel, restage)
            future = _RecvFuture(try_send, self._send_waits, deadline, cancel)
            if flags & NOBLOCK:
                future.done()
            return future

    # ── Serialization helpers ────────────────────────────────────────

    def send_string(
        self, u: str, flags: int = 0, encoding: str = "utf-8"
    ) -> FutureResult[None]:
        return cast(FutureResult[None], self.send(u.encode(encoding), flags))

    async def recv_string(self, flags: int = 0, encoding: str = "utf-8") -> str:
        return (await self.recv(flags)).decode(encoding)

    def send_json(self, obj: Any, flags: int = 0, **kwargs: Any) -> FutureResult[None]:
        return cast(
            FutureResult[None],
            self.send(json.dumps(obj, **kwargs).encode("utf-8"), flags),
        )

    async def recv_json(self, flags: int = 0, **kwargs: Any) -> Any:
        return json.loads(await self.recv(flags), **kwargs)

    def send_pyobj(
        self, obj: Any, flags: int = 0, protocol: int = -1
    ) -> FutureResult[None]:
        return cast(FutureResult[None], self.send(pickle.dumps(obj, protocol), flags))

    async def recv_pyobj(self, flags: int = 0) -> Any:
        return pickle.loads(await self.recv(flags))

    @overload
    def send_serialized[T](
        self,
        msg: T,
        serialize: Callable[[T], Iterable[Sendable]],
        flags: int,
        copy: Literal[False],
        *,
        track: Literal[True],
        routing_id: int | None = None,
        group: str | None = None,
    ) -> FutureResult[MessageTracker]: ...

    @overload
    def send_serialized[T](
        self,
        msg: T,
        serialize: Callable[[T], Iterable[Sendable]],
        flags: int = 0,
        *,
        copy: Literal[False],
        track: Literal[True],
        routing_id: int | None = None,
        group: str | None = None,
    ) -> FutureResult[MessageTracker]: ...

    @overload
    def send_serialized[T](
        self,
        msg: T,
        serialize: Callable[[T], Iterable[Sendable]],
        flags: int = 0,
        copy: bool = True,
        *,
        track: bool = False,
        routing_id: int | None = None,
        group: str | None = None,
    ) -> FutureResult[MessageTracker | None]: ...

    def send_serialized(
        self,
        msg,
        serialize,
        flags=0,
        copy=True,
        *,
        track=False,
        routing_id=None,
        group=None,
    ):
        frames = serialize(msg)
        return self.send_multipart(
            frames,
            flags=flags,
            copy=copy,
            track=track,
            routing_id=routing_id,
            group=group,
        )

    @overload
    async def recv_serialized[T](
        self,
        deserialize: Callable[[list[bytes]], T],
        flags: int = 0,
        copy: Literal[True] = True,
    ) -> T: ...

    @overload
    async def recv_serialized[T](
        self,
        deserialize: Callable[[list[Frame]], T],
        flags: int = 0,
        *,
        copy: Literal[False],
    ) -> T: ...

    @overload
    async def recv_serialized[T](
        self, deserialize: Callable[[list[Frame]], T], flags: int, copy: Literal[False]
    ) -> T: ...

    @overload
    async def recv_serialized[T](
        self,
        deserialize: Callable[[list[bytes] | list[Frame]], T],
        flags: int = 0,
        copy: bool = True,
    ) -> T: ...

    async def recv_serialized(self, deserialize, flags=0, copy=True):
        frames = await self.recv_multipart(flags=flags, copy=copy)
        return deserialize(frames)

    # ── Subscriptions ────────────────────────────────────────────────

    # Note: subscribe(), unsubscribe(), join(), leave() inherited from base

    # ── Monitoring ───────────────────────────────────────────────────

    # Note: monitor(), connections(), connection_info() inherited from base

    # ── Lifecycle ────────────────────────────────────────────────────

    async def poll(self, timeout: int | None = None, flags: int = POLLIN) -> int:
        p = Poller()
        p.register(self, flags)
        evts = await p.poll(timeout)
        for sock, mask in evts:
            if sock is self:
                return mask
        return 0

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: types.TracebackType | None = None,
    ) -> bool:
        self.close()
        return False


def _new_poll_threads() -> None:
    """A waiting poll keeps a thread. An event loop has only few of its own."""
    global _poll_threads
    _poll_threads = ThreadPoolExecutor(1000, "pyomq-poll")


def _end_polls() -> None:
    for cancel in list(_running_polls):
        cancel.cancel()


_poll_threads: ThreadPoolExecutor
_running_polls: set[_native.PollCancel] = set()
_new_poll_threads()
if sys.platform != "win32":
    os.register_at_fork(after_in_child=_new_poll_threads)
# Python joins the threads of all pools when it ends, before `atexit` runs. It
# calls this first.
cast(Any, threading)._register_atexit(_end_polls)


class Poller(_PollerBase[Socket]):
    """Async poller for ZMQ sockets."""

    async def poll(self, timeout: int | None = None) -> list[tuple[Socket, int]]:
        if not self._sockets:
            await asyncio.sleep(max(timeout or 0, 0) / 1000)
            return []
        pollin, pollout, fds = self._interest()
        t = None if (timeout is None or timeout < 0) else int(timeout)
        ready = _native.wait_ready(pollin, pollout, 0, None, fds)
        if not ready and t != 0:
            loop = asyncio.get_running_loop()
            cancel = _native.PollCancel()
            sockets = [s for s, _ in self._sockets.values() if isinstance(s, Socket)]
            polls = [_running_polls, *(s._polls for s in sockets)]
            for running in polls:
                running.add(cancel)
            try:
                ready = await loop.run_in_executor(
                    _poll_threads,
                    _native.wait_ready,
                    pollin,
                    pollout,
                    t,
                    cancel,
                    fds,
                )
            finally:
                # The thread waits on after a cancellation of this task.
                cancel.cancel()
                for running in polls:
                    running.discard(cancel)
            if not ready:
                # Raises if close() ended the wait.
                ready = _native.wait_ready(pollin, pollout, 0, None, fds)
        return self._results(ready)


class Context(_SyncContext[Socket]):
    """Async context for creating ZMQ sockets."""

    def __init__(
        self,
        io_threads: int | _SyncContext = 1,
        shadow: _SyncContext | int = 0,
        *,
        _shadow_ctx: _SyncContext | None = None,
    ) -> None:
        if isinstance(io_threads, _SyncContext):
            if shadow != 0 or _shadow_ctx is not None:
                raise TypeError("shadow context specified more than once")
            shadow = io_threads
            io_threads = 1
        if shadow != 0:
            if _shadow_ctx is not None:
                raise TypeError("shadow context specified more than once")
            if not isinstance(shadow, _SyncContext):
                raise TypeError("shadow must be a pyomq Context")
            _shadow_ctx = shadow
        if _shadow_ctx is not None:
            if isinstance(_shadow_ctx._ctx, _native.Context):
                self._ctx = _native.AsyncContext.shadow_sync(_shadow_ctx._ctx)
            else:
                self._ctx = _shadow_ctx._ctx
            self._is_shadow = True
        else:
            self._ctx = _native.AsyncContext(io_threads)
            self._is_shadow = False
        self._init_state(_shadow_ctx)

    def _new_socket(self, socket_type, socket_class):
        native = cast(_native.AsyncContext, self._ctx).socket(socket_type)
        cls = socket_class or Socket
        s = cast(Any, object.__new__(cls))
        s._sock = native
        s._context = self
        s._closed = False
        s._last_endpoint = b""
        s._pid = os.getpid()
        s._binds = []
        s._connects = []
        s._init_socket_state(native, self)
        return s

    @classmethod
    def from_share_key(cls, key: int) -> Self:
        obj = object.__new__(cls)
        obj._ctx = _native.AsyncContext.from_share_key(key)
        obj._is_shadow = True
        obj._init_state()
        return obj


__all__ = ["Context", "Poller", "Socket"]
