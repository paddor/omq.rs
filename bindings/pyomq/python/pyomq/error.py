"""Error hierarchy mirroring pyzmq's ``zmq.error``.

``ZMQBaseError`` is the root exception (above ``ZMQError``), matching
pyzmq's hierarchy. ``ZMQBindError`` is a sibling of ``ZMQError`` under
``ZMQBaseError``, not a subclass of ``ZMQError``.
"""

from __future__ import annotations

import builtins
import errno as _errno
from typing import Final

from ._native import ZMQBaseError, ZMQError

__all__ = [
    "Again",
    "ContextTerminated",
    "InterruptedSystemCall",
    "NotImplementedError",
    "ZMQBaseError",
    "ZMQBindError",
    "ZMQError",
    "ZMQVersionError",
    "from_native",
]


class Again(ZMQError):
    """Non-blocking call would block (``EAGAIN`` / timeout elapsed)."""


class ContextTerminated(ZMQError):
    """Operation issued against a closed socket or Context (``ETERM``)."""


class NotImplementedError(ZMQError):
    """The requested option / feature is not implemented in pyomq."""


class ZMQBindError(ZMQBaseError):
    """Binding failed (e.g. ``bind_to_random_port`` exhausted all tries)."""


class InterruptedSystemCall(ZMQError):
    """Interrupted system call (``EINTR``). Never raised by pyomq."""


class ZMQVersionError(builtins.NotImplementedError, ZMQBaseError):
    """Feature requires a newer libzmq than the emulated version."""


ETERM: Final = 156384765

_BY_ERRNO: Final[dict[int, type[ZMQError]]] = {
    _errno.EAGAIN: Again,
    _errno.ETIMEDOUT: Again,
    ETERM: ContextTerminated,
    _errno.ENOSYS: NotImplementedError,
}


def from_native(exc: ZMQError) -> ZMQError:
    """Promote a native ZMQError to the most specific subclass."""
    if type(exc) is not ZMQError:
        return exc  # is one already
    cls = _BY_ERRNO.get(getattr(exc, "errno", None) or -1, ZMQError)
    new = cls(str(exc))
    new.errno = getattr(exc, "errno", None)  # type: ignore[attr-defined]
    return new
