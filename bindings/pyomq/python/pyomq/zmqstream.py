"""ZMQStream: tornado IOLoop integration for pyomq sockets.

Registers the socket's FD with the tornado IOLoop. When the fd
signals readability, drains available messages and invokes the
on_recv callback, and sends the messages that found the socket's
queue full.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections import deque
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Literal, overload

import pyomq

from ._typing import Sendable, _BytesOption, _IntOption

if TYPE_CHECKING:
    from tornado.ioloop import IOLoop

type SendCallback = Callable[[Sequence[Sendable], pyomq.MessageTracker | None], object]
type _Send = Callable[[list[Sendable]], pyomq.MessageTracker | None]

# Seconds of receiving until the event loop gets its turn.
_RECV_TIME = 0.01


def _get_IOLoop() -> type[IOLoop]:
    from tornado.ioloop import IOLoop

    return IOLoop


class ZMQStream:
    """Integration layer for pyomq sockets with Tornado IOLoop."""

    socket: pyomq.Socket
    io_loop: IOLoop
    _recv_callback: Callable[[Any], object] | None
    _recv_copy: bool
    _recv_scheduled: bool
    _send_callback: SendCallback | None
    _closed: bool
    _fd: int
    _watching: bool
    # Messages that found the socket's queue full.
    _unsent: deque[tuple[_Send, list[Sendable], SendCallback | None]]

    def __init__(self, socket: pyomq.Socket, io_loop: IOLoop | None = None) -> None:
        IOLoop = _get_IOLoop()
        self.socket = socket
        self.io_loop = io_loop or IOLoop.current()
        self._recv_callback = None
        self._recv_copy = True
        self._recv_scheduled = False
        self._send_callback = None
        self._closed = False
        self._fd = socket.getsockopt(pyomq.FD)
        self._watching = False
        self._unsent = deque()

    @overload
    def on_recv(
        self,
        callback: Callable[[list[bytes]], object] | None,
        copy: Literal[True] = True,
    ) -> None: ...

    @overload
    def on_recv(
        self,
        callback: Callable[[list[pyomq.Frame]], object] | None,
        copy: Literal[False],
    ) -> None: ...

    @overload
    def on_recv(
        self,
        callback: Callable[[list[bytes] | list[pyomq.Frame]], object] | None,
        copy: bool = True,
    ) -> None: ...

    def on_recv(self, callback, copy=True):
        """Set a callback to be invoked when messages are received."""
        self._recv_callback = callback
        self._recv_copy = copy
        if callback is None:
            self._stop_watching()
        elif self._watching:
            # The wake for a message that is there may be over.
            self._recv_later()
        else:
            self._start_watching()

    def on_send(self, callback: SendCallback | None) -> None:
        """Set a callback to be invoked when sends complete."""
        self._send_callback = callback

    def stop_on_recv(self) -> None:
        """Stop receiving messages."""
        self.on_recv(None)

    def stop_on_send(self) -> None:
        """Stop receiving send completion callbacks."""
        self._send_callback = None

    def send(
        self,
        msg: Sendable,
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
        callback: SendCallback | None = None,
        **kwargs: Any,
    ) -> pyomq.MessageTracker | None:
        """Send a message, as ``send_multipart()`` does."""

        def send(parts: list[Sendable]) -> pyomq.MessageTracker | None:
            return self.socket.send(
                parts[0], flags | pyomq.NOBLOCK, copy=copy, track=track
            )

        return self._send(send, [msg], copy, callback)

    def send_multipart(
        self,
        msg_list: Sequence[Sendable],
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
        callback: SendCallback | None = None,
        **kwargs: Any,
    ) -> pyomq.MessageTracker | None:
        """Send a multipart message. This never blocks the event loop.

        If the socket's queue is full, the message goes out once there is
        space. The tracker is then only for the callback.
        """

        def send(parts: list[Sendable]) -> pyomq.MessageTracker | None:
            return self.socket.send_multipart(
                parts, flags | pyomq.NOBLOCK, copy=copy, track=track
            )

        return self._send(send, list(msg_list), copy, callback)

    def _send(
        self,
        send: _Send,
        parts: list[Sendable],
        copy: bool,
        callback: SendCallback | None,
    ) -> pyomq.MessageTracker | None:
        if callback is None:
            callback = self._send_callback
        if not self._unsent:
            try:
                tracker = send(parts)
            except pyomq.Again:
                pass
            else:
                if callback is not None:
                    callback(parts, tracker)
                return tracker
        if copy:
            # The caller can change its buffers once this returns.
            parts = [
                part
                if isinstance(part, bytes | pyomq.Frame)
                else bytes(memoryview(part))
                for part in parts
            ]
        self._unsent.append((send, parts, callback))
        self._start_watching()
        return None

    def sending(self) -> bool:
        """Whether messages wait for space in the socket's queue."""
        return bool(self._unsent)

    def receiving(self) -> bool:
        """Whether there is a callback for received messages."""
        return self._recv_callback is not None

    def flush(self, flag: int = 3, limit: int | None = None) -> None:
        """Flush pending messages."""
        if flag & 1 and self._recv_callback:
            self._handle_recv()
        if flag & 2:
            self._handle_send()

    def _handle_events(self, fd: int | None = None, events: int | None = None) -> None:
        """Internal handler for IOLoop events."""
        if self._closed:
            return
        try:
            os.read(self._fd, 8)
        except OSError:
            pass
        self._recv_for_a_while()
        # A receive that finds nothing consumes the wake for a send too.
        self._handle_send()

    def _handle_send(self) -> None:
        """Send what waits, until the queue is full again."""
        try:
            while self._unsent and not self._closed:
                send, parts, callback = self._unsent.popleft()
                try:
                    tracker = send(parts)
                except pyomq.Again:
                    self._unsent.appendleft((send, parts, callback))
                    return
                if callback is not None:
                    callback(parts, tracker)
        except Exception:
            # Nothing signals again for the messages behind this one.
            self.io_loop.add_callback(self._handle_send)
            raise
        self._stop_watching()

    def _recv_later(self) -> None:
        if not self._recv_scheduled:
            self._recv_scheduled = True
            self.io_loop.add_callback(self._recv_for_a_while, True)

    def _recv_for_a_while(self, scheduled: bool = False) -> None:
        if scheduled:
            self._recv_scheduled = False
        self._handle_recv(time.monotonic() + _RECV_TIME)

    def _handle_recv(self, deadline: float | None = None) -> None:
        """Drain and invoke callback for all available messages."""
        # The callback can stop receiving or close the stream.
        while self._recv_callback is not None and not self._closed:
            try:
                parts = self.socket.recv_multipart(
                    pyomq.NOBLOCK,
                    copy=self._recv_copy,
                )
            except pyomq.Again:
                break
            except Exception:
                break
            try:
                result = self._recv_callback(parts)
            except Exception:
                # Nothing signals again for the messages behind this one.
                self._recv_later()
                raise
            if asyncio.iscoroutine(result):
                asyncio.ensure_future(result)
            if deadline is not None and time.monotonic() >= deadline:
                self._recv_later()
                break

    def _start_watching(self) -> None:
        """Register the socket FD with the IOLoop."""
        if self._closed or self._watching:
            return
        fd = self._fd
        handler = self._handle_events
        io_loop = self.io_loop

        def _do_add() -> None:
            if self._closed or self._watching or not self._wants_events():
                return
            try:
                io_loop.add_handler(fd, handler, _get_IOLoop().READ)
                self._watching = True
            except Exception:
                return
            # Nothing signals again for what happened before.
            self._recv_for_a_while()
            self._handle_send()

        try:
            io_loop.add_callback(_do_add)
        except RuntimeError:
            _do_add()

    def _wants_events(self) -> bool:
        return self.receiving() or self.sending()

    def _stop_watching(self) -> None:
        """Unregister the socket FD from the IOLoop if nothing waits for it."""
        if not self._watching or (self._wants_events() and not self._closed):
            return
        self._watching = False
        try:
            self.io_loop.remove_handler(self._fd)
        except Exception:  # noqa BLE001
            pass

    def close(self, linger: int | None = None) -> None:
        """Close the stream and its socket.

        Messages that found the socket's queue full are lost.
        """
        if self._closed:
            return
        self._closed = True
        self._stop_watching()
        self._unsent.clear()
        self.socket.close(linger)

    def setsockopt(self, opt: int, value: int | bytes) -> None:
        """Set a socket option."""
        return self.socket.setsockopt(opt, value)

    @overload
    def getsockopt(self, opt: _BytesOption) -> bytes: ...

    @overload
    def getsockopt(self, opt: _IntOption) -> int: ...

    @overload
    def getsockopt(self, opt: Literal[32]) -> bytes | None: ...

    @overload
    def getsockopt(self, opt: int) -> int | bytes | None: ...

    def getsockopt(self, opt):
        """Get a socket option."""
        return self.socket.getsockopt(opt)

    @property
    def closed(self) -> bool:
        """Whether the stream is closed."""
        return self._closed
