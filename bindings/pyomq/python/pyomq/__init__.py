"""pyomq - Python binding for omq.rs.

Drop-in pyzmq replacement on the common path. Use as::

    import pyomq as zmq

The Socket / Context API mirrors pyzmq's surface; constants
(``zmq.PUSH``, ``zmq.SUBSCRIBE``, ``zmq.LINGER`` ...) match libzmq's
integer values, so existing pyzmq code typically just works.

For asynchronous code::

    import pyomq.asyncio as zmq_async
"""

from __future__ import annotations

import atexit
import contextlib
import errno as _errno
import itertools
import json
import os
import pickle
import random
import select as _select
import sys
import threading
import time
import types
import weakref
from collections.abc import Buffer, Callable, Iterable, Iterator
from typing import (
    TYPE_CHECKING,
    Any,
    Final,
    Literal,
    Protocol,
    Self,
    cast,
    overload,
)

from . import _native, _zap
from . import error as error
from ._native import (
    AFFINITY,
    BACKLOG,
    CHANNEL,
    CLIENT,
    CONFLATE,
    CURVE_PUBLICKEY,
    CURVE_SECRETKEY,
    CURVE_SERVER,
    CURVE_SERVERKEY,
    DEALER,
    DISH,
    DONTWAIT,
    GATHER,
    HANDSHAKE_IVL,
    HEARTBEAT_IVL,
    HEARTBEAT_TIMEOUT,
    HEARTBEAT_TTL,
    IDENTITY,
    IMMEDIATE,
    IPV6,
    LINGER,
    MAXMSGSIZE,
    NOBLOCK,
    OMQ_COMPRESSION_AUTO_TRAIN,
    OMQ_COMPRESSION_DICT,
    OMQ_COMPRESSION_LEVEL,
    OMQ_MAX_MESSAGE_PARTS,
    OMQ_MAX_PEER_SUBSCRIPTIONS,
    OMQ_ON_MUTE,
    OMQ_ON_MUTE_BLOCK,
    OMQ_ON_MUTE_DROP_NEWEST,
    OMQ_ON_MUTE_DROP_OLDEST,
    OMQ_QUIC_CERT_PEM,
    OMQ_QUIC_KEY_PEM,
    OMQ_QUIC_MAX_READY_PEERS,
    OMQ_QUIC_SERVER_NAME,
    OMQ_QUIC_STREAM_WINDOW,
    OMQ_QUIC_TRUST_PEM,
    OMQ_QUIC_TRUST_SYSTEM,
    PAIR,
    PEER,
    PUB,
    PULL,
    PUSH,
    RADIO,
    RCVHWM,
    RCVMORE,
    RCVTIMEO,
    RECONNECT_IVL,
    RECONNECT_IVL_MAX,
    REP,
    REQ,
    ROUTER,
    ROUTER_MANDATORY,
    SCATTER,
    SERVER,
    SNDHWM,
    SNDMORE,
    SNDTIMEO,
    STREAM,
    SUB,
    SUBSCRIBE,
    TCP_KEEPALIVE,
    TCP_KEEPALIVE_CNT,
    TCP_KEEPALIVE_IDLE,
    TCP_KEEPALIVE_INTVL,
    TYPE,
    UNSUBSCRIBE,
    XPUB,
    XSUB,
    Frame,
    backend_name,
    version,
)
from .error import (
    Again,
    ContextTerminated,
    InterruptedSystemCall,
    ZMQBaseError,
    ZMQBindError,
    ZMQError,
    ZMQVersionError,
)
from .error import (
    NotImplementedError as ZMQNotImplementedError,
)

if TYPE_CHECKING:
    from .asyncio import Socket as AsyncSocket

# ── Constants ─────────────────────────────────────────────────────────

POLLIN: Final = 1
POLLOUT: Final = 2
POLLERR: Final = 4
POLLPRI: Final = 8
HWM: Final = 1

# Windows specific constants
_IS_WINDOWS: Final[bool] = sys.platform == "win32"
_WAKEUP_MODE_NONE: Final = 0
_WAKEUP_MODE_ASYNC: Final = 1
_WAKEUP_MODE_SYNC: Final = 2

ROUTING_ID: Final = 5
LAST_ENDPOINT: Final = 32
FD: Final = 14
EVENTS: Final = 15
MECHANISM: Final = 43
SNDBUF: Final = 11
RCVBUF: Final = 12
RATE: Final = 8
CONNECT_TIMEOUT: Final = 79
XPUB_VERBOSE: Final = 40
XPUB_VERBOSER: Final = 78
PROBE_ROUTER: Final = 51
REQ_CORRELATE: Final = 52
REQ_RELAXED: Final = 53
ROUTER_HANDOVER: Final = 56
IPV4ONLY: Final = 31
TCP_ACCEPT_FILTER: Final = 38
TCP_MAXRT: Final = 80
MULTICAST_HOPS: Final = 25
RECOVERY_IVL: Final = 9
RECONNECT_STOP: Final = 109
PLAIN_SERVER: Final = 44
PLAIN_USERNAME: Final = 45
PLAIN_PASSWORD: Final = 46
ZAP_DOMAIN: Final = 55

FORWARDER: Final = 2
QUEUE: Final = 3
STREAMER: Final = 1

NULL: Final = 0
PLAIN: Final = 1
CURVE: Final = 2

COPY_THRESHOLD: Final = 65536

# errno constants (pyzmq exposes these at top level)
EFSM: Final = 156384763
ENOCOMPATPROTO: Final = 156384764
ETERM: Final = error.ETERM
EMTHREAD: Final = 156384766
ENOTSOCK: Final[int] = _errno.ENOTSOCK
EPROTONOSUPPORT: Final[int] = _errno.EPROTONOSUPPORT
ENOBUFS: Final[int] = _errno.ENOBUFS
ENETDOWN: Final[int] = _errno.ENETDOWN
ECONNREFUSED: Final[int] = _errno.ECONNREFUSED
EINPROGRESS: Final[int] = _errno.EINPROGRESS
EAGAIN: Final[int] = _errno.EAGAIN
ENOTSUP: Final[int] = _errno.ENOTSUP
EINVAL: Final[int] = _errno.EINVAL
EFAULT: Final[int] = _errno.EFAULT
ENOMEM: Final[int] = _errno.ENOMEM
ENODEV: Final[int] = _errno.ENODEV
EMSGSIZE: Final[int] = _errno.EMSGSIZE
EAFNOSUPPORT: Final[int] = _errno.EAFNOSUPPORT
ENETUNREACH: Final[int] = _errno.ENETUNREACH
ECONNABORTED: Final[int] = _errno.ECONNABORTED
ECONNRESET: Final[int] = _errno.ECONNRESET
ENOTCONN: Final[int] = _errno.ENOTCONN
ETIMEDOUT: Final[int] = _errno.ETIMEDOUT
EHOSTUNREACH: Final[int] = _errno.EHOSTUNREACH
ENETRESET: Final[int] = _errno.ENETRESET
EADDRINUSE: Final[int] = _errno.EADDRINUSE
EADDRNOTAVAIL: Final[int] = _errno.EADDRNOTAVAIL

__version__: Final[str] = version()
zmq_version_info: Final[tuple[int, int, int]] = (4, 3, 4)

from ._tracker import MessageTracker, NotDone
from ._typing import (
    AuthCallback,
    ConnectionInfo,
    CurveAuth,
    FutureResult,
    MonitorEvent,
    PlainAuth,
    Sendable,
    SupportsFileno,
    _BytesOption,
    _IntOption,
)

# A program may end without term() while a peer is being authenticated.
atexit.register(_native._end_callbacks)

# ── Top-level functions ──────────────────────────────────────────────


_STRERROR: Final[dict[int, str]] = {
    EFSM: "Operation cannot be accomplished in current state",
    ENOCOMPATPROTO: "The protocol is not compatible with the socket type",
    ETERM: "Context was terminated",
    EMTHREAD: "No thread available",
}


def strerror(errno: int) -> str:
    return _STRERROR.get(errno) or os.strerror(errno)


def zmq_version() -> str:
    return "{:d}.{:d}.{:d}".format(*zmq_version_info)


def pyomq_version() -> str:
    return __version__


def pyomq_version_info() -> tuple[int, ...]:
    parts = __version__.split(".")
    return tuple(int(p) for p in parts[:3])


def has(capability: str) -> bool:
    cap = capability.lower()
    if cap in ("ipc", "inproc"):
        return True
    if hasattr(_native, "has_feature"):
        return _native.has_feature(cap)
    return False


def curve_keypair() -> tuple[bytes, bytes]:
    if not hasattr(_native, "curve_keypair"):
        raise ZMQNotImplementedError("curve feature not compiled")
    return _native.curve_keypair()


def curve_public(secret_key: bytes | str) -> bytes:
    if not hasattr(_native, "curve_public"):
        raise ZMQNotImplementedError("curve feature not compiled")
    if isinstance(secret_key, str):
        secret_key = secret_key.encode("ascii")
    return _native.curve_public(secret_key)


PeerInfo = _native.PeerInfo
Identity = _native.Identity
PeerAuthentication = _native.PeerAuthentication
PeerDiagnostics = _native.PeerDiagnostics


# ── Socket option attribute map ──────────────────────────────────────

_TYPE_NAMES: Final[dict[int, str]] = {
    PAIR: "PAIR",
    PUB: "PUB",
    SUB: "SUB",
    REQ: "REQ",
    REP: "REP",
    DEALER: "DEALER",
    ROUTER: "ROUTER",
    PULL: "PULL",
    PUSH: "PUSH",
    XPUB: "XPUB",
    XSUB: "XSUB",
    SERVER: "SERVER",
    CLIENT: "CLIENT",
    RADIO: "RADIO",
    DISH: "DISH",
    GATHER: "GATHER",
    SCATTER: "SCATTER",
    PEER: "PEER",
    CHANNEL: "CHANNEL",
    STREAM: "STREAM",
}


# ── MessageTracker / Message / Frame (pyzmq compat) ─────────────────


Message = Frame


class _SocketScope(Protocol):
    @property
    def closed(self) -> bool: ...

    def unbind(self, addr: str | bytes) -> None: ...

    def disconnect(self, addr: str | bytes) -> None: ...


class _SocketContext[S: _SocketScope]:
    """Temporary bind or connect scope, compatible with pyzmq."""

    def __init__(
        self,
        socket: S,
        kind: Literal["bind", "connect"],
        addr: str | bytes,
    ) -> None:
        self.socket = socket
        self.kind = kind
        self.addr = addr

    def __repr__(self) -> str:
        return f"<SocketContext({self.kind}={self.addr!r})>"

    def __enter__(self) -> S:
        return self.socket

    def __exit__(self, *args: object) -> None:
        if self.socket.closed:
            return
        if self.kind == "bind":
            self.socket.unbind(self.addr)
        else:
            self.socket.disconnect(self.addr)


def _recv_target(buffer: Any, nbytes: int) -> memoryview:
    """Where to copy a received frame. A bad buffer must not cost a message."""
    view = memoryview(buffer)
    if view.readonly:
        raise BufferError("recv_into() requires a writable buffer")
    if nbytes < 0:
        raise ValueError("recv_into() requires nbytes >= 0")
    try:
        target = view.cast("B")
    except TypeError as e:
        raise BufferError("recv_into() requires a contiguous buffer") from e
    if nbytes > target.nbytes:
        raise ValueError(f"{nbytes=} is too big for a buffer of {target.nbytes} bytes")
    return target[:nbytes] if nbytes else target


def _copy_received(data: Buffer, target: memoryview) -> int:
    source = memoryview(data).cast("B")
    size = min(source.nbytes, target.nbytes)
    target[:size] = source[:size]
    return source.nbytes


# ── Socket wrapper ───────────────────────────────────────────────────


# Socket option descriptor for IDE autocomplete support
class _SocketOptionDescriptor[T]:
    """Descriptor for socket options providing IDE autocomplete."""

    def __init__(self, option_code: int) -> None:
        self.option_code = option_code

    @overload
    def __get__(self, obj: None, objtype: type[object] | None = None) -> Self: ...

    @overload
    def __get__(
        self, obj: _SocketOptionsBase, objtype: type[object] | None = None
    ) -> T: ...

    def __get__(self, obj, objtype=None):
        if obj is None:
            return self
        if self.option_code == LAST_ENDPOINT:
            return cast(T, obj._last_endpoint)
        return cast(T, obj.getsockopt(self.option_code))

    def __set__(self, obj: _SocketOptionsBase, value: T) -> None:
        obj.setsockopt(self.option_code, cast(int | bytes, value))


class _SocketOwnerContext(Protocol):
    def _namespace_inproc[T: (str, bytes)](self, endpoint: T) -> T: ...


class _NativeSocketOptions(Protocol):
    def setsockopt(self, option: int, value: int | bytes) -> None: ...

    @overload
    def getsockopt(self, option: _BytesOption | Literal[32]) -> bytes: ...

    @overload
    def getsockopt(self, option: _IntOption) -> int: ...

    @overload
    def getsockopt(self, option: int) -> int | bytes: ...


class _NativeSocket(_NativeSocketOptions, Protocol):
    """Common native operations used by the sync and async facades."""

    def set_curve_auth(self, auth: CurveAuth) -> None: ...
    def set_plain_auth(self, auth: PlainAuth) -> None: ...
    def _set_zap_auth(
        self, callback: Callable[[str, bytes, PeerInfo], object]
    ) -> None: ...
    def set_ip_allowlist(self, addresses: Iterable[str] | None) -> None: ...
    def bind(self, endpoint: str) -> str: ...
    def connect(self, endpoint: str) -> None: ...
    def unbind(self, endpoint: str) -> None: ...
    def disconnect(self, endpoint: str) -> None: ...
    def subscribe(self, prefix: bytes) -> None: ...
    def unsubscribe(self, prefix: bytes) -> None: ...
    def join(self, group: bytes) -> None: ...
    def leave(self, group: bytes) -> None: ...
    def monitor(self) -> _native.Monitor: ...
    def connections(self) -> list[ConnectionInfo]: ...
    def connection_info(self, connection_id: int) -> ConnectionInfo | None: ...
    def close(self, linger: int | None = None) -> None: ...


class _SocketOptionsBase[
    NativeSocketT: _NativeSocketOptions,
    SocketContextT: _SocketOwnerContext,
]:
    """Base class with socket option descriptors and shared methods."""

    # Attributes (subclasses must define these)
    # Concrete subclasses initialize and narrow these private handles. Shared
    # methods never replace them with a different socket or context kind.
    _sock: NativeSocketT
    _context: SocketContextT

    _closed: bool
    _last_endpoint: bytes

    # Socket options
    affinity = _SocketOptionDescriptor[int](AFFINITY)
    identity = _SocketOptionDescriptor[bytes](IDENTITY)
    routing_id = _SocketOptionDescriptor[bytes](ROUTING_ID)
    rcvmore = _SocketOptionDescriptor[int](RCVMORE)
    sndhwm = _SocketOptionDescriptor[int](SNDHWM)
    rcvhwm = _SocketOptionDescriptor[int](RCVHWM)
    linger = _SocketOptionDescriptor[int](LINGER)
    reconnect_ivl = _SocketOptionDescriptor[int](RECONNECT_IVL)
    reconnect_ivl_max = _SocketOptionDescriptor[int](RECONNECT_IVL_MAX)
    backlog = _SocketOptionDescriptor[int](BACKLOG)
    maxmsgsize = _SocketOptionDescriptor[int](MAXMSGSIZE)
    max_message_parts = _SocketOptionDescriptor[int](OMQ_MAX_MESSAGE_PARTS)
    max_peer_subscriptions = _SocketOptionDescriptor[int](OMQ_MAX_PEER_SUBSCRIPTIONS)
    rcvtimeo = _SocketOptionDescriptor[int](RCVTIMEO)
    sndtimeo = _SocketOptionDescriptor[int](SNDTIMEO)
    ipv6 = _SocketOptionDescriptor[int](IPV6)
    immediate = _SocketOptionDescriptor[int](IMMEDIATE)
    router_mandatory = _SocketOptionDescriptor[int](ROUTER_MANDATORY)
    tcp_keepalive = _SocketOptionDescriptor[int](TCP_KEEPALIVE)
    tcp_keepalive_idle = _SocketOptionDescriptor[int](TCP_KEEPALIVE_IDLE)
    tcp_keepalive_cnt = _SocketOptionDescriptor[int](TCP_KEEPALIVE_CNT)
    tcp_keepalive_intvl = _SocketOptionDescriptor[int](TCP_KEEPALIVE_INTVL)
    heartbeat_ivl = _SocketOptionDescriptor[int](HEARTBEAT_IVL)
    heartbeat_ttl = _SocketOptionDescriptor[int](HEARTBEAT_TTL)
    heartbeat_timeout = _SocketOptionDescriptor[int](HEARTBEAT_TIMEOUT)
    handshake_ivl = _SocketOptionDescriptor[int](HANDSHAKE_IVL)
    conflate = _SocketOptionDescriptor[int](CONFLATE)
    curve_server = _SocketOptionDescriptor[int](CURVE_SERVER)
    curve_publickey = _SocketOptionDescriptor[bytes](CURVE_PUBLICKEY)
    curve_secretkey = _SocketOptionDescriptor[bytes](CURVE_SECRETKEY)
    curve_serverkey = _SocketOptionDescriptor[bytes](CURVE_SERVERKEY)
    on_mute = _SocketOptionDescriptor[int](OMQ_ON_MUTE)
    compression_level = _SocketOptionDescriptor[int](OMQ_COMPRESSION_LEVEL)
    compression_dict = _SocketOptionDescriptor[bytes](OMQ_COMPRESSION_DICT)
    compression_auto_train = _SocketOptionDescriptor[int](OMQ_COMPRESSION_AUTO_TRAIN)
    quic_cert_pem = _SocketOptionDescriptor[bytes](OMQ_QUIC_CERT_PEM)
    quic_key_pem = _SocketOptionDescriptor[bytes](OMQ_QUIC_KEY_PEM)
    quic_trust_pem = _SocketOptionDescriptor[bytes](OMQ_QUIC_TRUST_PEM)
    quic_server_name = _SocketOptionDescriptor[bytes](OMQ_QUIC_SERVER_NAME)
    quic_trust_system = _SocketOptionDescriptor[int](OMQ_QUIC_TRUST_SYSTEM)
    quic_stream_window = _SocketOptionDescriptor[int](OMQ_QUIC_STREAM_WINDOW)
    quic_max_ready_peers = _SocketOptionDescriptor[int](OMQ_QUIC_MAX_READY_PEERS)

    sndbuf = _SocketOptionDescriptor[int](SNDBUF)
    rcvbuf = _SocketOptionDescriptor[int](RCVBUF)
    mechanism = _SocketOptionDescriptor[int](MECHANISM)
    plain_server = _SocketOptionDescriptor[int](PLAIN_SERVER)
    plain_username = _SocketOptionDescriptor[bytes](PLAIN_USERNAME)
    plain_password = _SocketOptionDescriptor[bytes](PLAIN_PASSWORD)
    zap_domain = _SocketOptionDescriptor[bytes](ZAP_DOMAIN)
    probe_router = _SocketOptionDescriptor[int](PROBE_ROUTER)
    req_correlate = _SocketOptionDescriptor[int](REQ_CORRELATE)
    req_relaxed = _SocketOptionDescriptor[int](REQ_RELAXED)
    router_handover = _SocketOptionDescriptor[int](ROUTER_HANDOVER)
    xpub_verbose = _SocketOptionDescriptor[int](XPUB_VERBOSE)
    xpub_verboser = _SocketOptionDescriptor[int](XPUB_VERBOSER)
    connect_timeout = _SocketOptionDescriptor[int](CONNECT_TIMEOUT)
    reconnect_stop = _SocketOptionDescriptor[int](RECONNECT_STOP)
    tcp_maxrt = _SocketOptionDescriptor[int](TCP_MAXRT)

    # pyzmq takes the names of options in any case, and `sub.subscribe = b"x"`.
    if not TYPE_CHECKING:

        def __setattr__(self, name: str, value: Any) -> None:
            if name in _MISSING_OPTIONS:
                raise AttributeError(f"PyOMQ does not have the option {name!r}")
            option = _OPTION_NAMES.get(name)
            if option is None:
                object.__setattr__(self, name, value)
                return
            if option in (SUBSCRIBE, UNSUBSCRIBE) and isinstance(value, str):
                value = value.encode()
            self.setsockopt(option, value)

        def __getattr__(self, name: str) -> Any:
            option = _OPTION_NAMES.get(name) or _STATE_OPTIONS.get(name)
            if option is None:
                kind = type(self).__name__
                raise AttributeError(f"{kind!r} object has no attribute {name!r}")
            return self.getsockopt(option)

    # ── Shared properties ────────────────────────────────────────────

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def context(self) -> SocketContextT:
        return self._context

    @property
    def socket_type(self) -> int:
        return self._sock.getsockopt(TYPE)

    @property
    def last_endpoint(self) -> bytes:
        return self._last_endpoint

    @property
    def underlying(self) -> Self:
        return self

    # ── Options ──────────────────────────────────────────────────────

    def setsockopt(self, option: int, value: int | bytes) -> None:
        try:
            return self._sock.setsockopt(option, value)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    @overload
    def getsockopt(self, option: _BytesOption) -> bytes: ...

    @overload
    def getsockopt(self, option: Literal[32]) -> bytes: ...

    @overload
    def getsockopt(
        self,
        option: _IntOption,
    ) -> int: ...

    @overload
    def getsockopt(self, option: int) -> int | bytes | None: ...

    def getsockopt(self, option):
        if option == LAST_ENDPOINT:
            return self._last_endpoint
        try:
            return self._sock.getsockopt(option)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def set(self, option: int, value: int | bytes) -> None:
        return self.setsockopt(option, value)

    @overload
    def get(self, option: _BytesOption) -> bytes: ...

    @overload
    def get(self, option: Literal[32]) -> bytes: ...

    @overload
    def get(
        self,
        option: _IntOption,
    ) -> int: ...

    @overload
    def get(self, option: int) -> int | bytes | None: ...

    def get(self, option):
        return self.getsockopt(option)

    def setsockopt_string(
        self, option: int, optval: str, encoding: str = "utf-8"
    ) -> None:
        return self.setsockopt(option, optval.encode(encoding))

    def getsockopt_string(self, option: int, encoding: str = "utf-8") -> str:
        v = self.getsockopt(option)
        if isinstance(v, bytes):
            return v.decode(encoding)
        return str(v)

    set_string = setsockopt_string
    get_string = getsockopt_string


def _in_any_case(options: dict[str, int]) -> dict[str, int]:
    return options | {name.upper(): option for name, option in options.items()}


_OPTION_NAMES = _in_any_case(
    {
        name: option.option_code
        for name, option in vars(_SocketOptionsBase).items()
        if isinstance(option, _SocketOptionDescriptor)
    }
    | {"subscribe": SUBSCRIBE, "unsubscribe": UNSUBSCRIBE}
)
_STATE_OPTIONS = _in_any_case(
    {"fd": FD, "events": EVENTS, "type": TYPE, "last_endpoint": LAST_ENDPOINT}
)
# An attribute of that name would look like the option and do nothing.
_MISSING_OPTIONS = _in_any_case(
    dict.fromkeys(
        (
            "bindtodevice",
            "connect_rid",
            "connect_routing_id",
            "disconnect_msg",
            "hello_msg",
            "hiccup_msg",
            "invert_matching",
            "router_notify",
            "router_raw",
            "socks_proxy",
            "stream_notify",
            "tos",
            "xpub_manual",
            "xpub_manual_last_value",
            "xpub_nodrop",
            "xpub_welcome_msg",
            "zap_enforce_domain",
        ),
        0,
    )
)


class _BaseSocket[
    NativeSocketT: _NativeSocket,
    SocketContextT: _SocketOwnerContext,
](_SocketOptionsBase[NativeSocketT, SocketContextT]):
    """Base class for Socket and asyncio.Socket.

    Split from _SocketOptionsBase since _ShadowSocket has a smaller API.

    """

    _closed: bool
    _pid: int
    _binds: list[str | bytes]
    _connects: list[str | bytes]
    # pyomq.auth: the context's authenticator is installed at creation or
    # before first use; see _zap. An explicit policy takes precedence.
    _zap_checked: bool = False
    _explicit_auth: bool = False

    def set_curve_auth(self, auth: CurveAuth) -> None:
        try:
            self._sock.set_curve_auth(auth)
            self._explicit_auth = True
        except _native.ZMQError as e:
            raise error.from_native(e) from None
        except AttributeError:
            raise ZMQNotImplementedError("curve feature not compiled")

    def set_plain_auth(self, auth: PlainAuth) -> None:
        """Configure PLAIN server admission before first socket use.

        Pass an iterable of exact ``(username, password)`` pairs or a callable
        receiving ``PeerInfo``. Each string must contain at most 255 ASCII
        VCHAR bytes. An empty iterable rejects every client. PLAIN
        authenticates clients but does not encrypt traffic.
        """
        try:
            self._sock.set_plain_auth(auth)
            self._explicit_auth = True
        except _native.ZMQError as e:
            raise error.from_native(e) from None
        except AttributeError:
            raise ZMQNotImplementedError("plain feature not compiled")

    def set_ip_allowlist(self, addresses: Iterable[str] | None) -> None:
        """Admit only these remote IP addresses on later binds.

        Pass exact IPv4 or IPv6 literals, or ``None`` to admit every peer.
        An empty iterable admits none. Ports are ignored, and IPv4-mapped
        IPv6 addresses match their IPv4 form. TCP, QUIC, and DART listeners
        close or refuse other peers before the handshake; UDP DISH drops
        their datagrams. Outbound connects, IPC, and inproc are unaffected.

        Raises ``ValueError`` naming the first invalid entry, leaving the
        current list in place. Raises ``ZMQError`` (``EINVAL``) while a
        TCP, QUIC, DART, or UDP endpoint is bound.
        """
        try:
            return self._sock.set_ip_allowlist(addresses)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def set_hwm(self, value: int) -> None:
        self.setsockopt(SNDHWM, value)
        self.setsockopt(RCVHWM, value)

    def get_hwm(self) -> int:
        return self.getsockopt(SNDHWM)

    hwm = property(get_hwm, set_hwm)
    HWM = hwm

    # ── Shared I/O methods ───────────────────────────────────────────

    def fileno(self) -> int:
        return self.getsockopt(FD)

    @overload
    def bind(self, addr: str) -> _SocketContext[Self]: ...

    @overload
    def bind(self, addr: bytes) -> _SocketContext[Self]: ...

    def bind(self, addr):
        endpoint = addr
        if isinstance(endpoint, bytes):
            endpoint = endpoint.decode("utf-8")
        try:
            if not self._zap_checked:
                _zap.attach(self)
            ep = self._sock.bind(self._context._namespace_inproc(endpoint))
            self._zap_checked = True  # in use: options are fixed
            self._last_endpoint = ep.encode() if isinstance(ep, str) else ep
            return _SocketContext(self, "bind", ep)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def bind_to_random_port(
        self,
        addr: str,
        min_port: int = 49152,
        max_port: int = 65536,
        max_tries: int = 100,
    ) -> int:
        """Bind to a free port in ``range(min_port, max_port)`` and return it.

        The system chooses it unless a limit is given.
        """
        if (min_port, max_port) == (49152, 65536):
            self.bind(f"{addr}:0")
            endpoint = self.last_endpoint
            if not endpoint:
                raise RuntimeError("bind did not report an endpoint")
            return int(endpoint.decode().rsplit(":", 1)[1])
        busy = {_errno.EADDRINUSE}
        if sys.platform == "win32":
            busy.add(_errno.WSAEACCES)  # the system reserves some ranges
        for _ in range(max_tries):
            port = random.randrange(min_port, max_port)
            try:
                self.bind(f"{addr}:{port}")
            except ZMQError as e:
                if e.errno not in busy:
                    raise
            else:
                return port
        raise error.ZMQBindError("Could not bind socket to random port.")

    def connect(
        self,
        addr: str | bytes,
    ) -> _SocketContext[Self]:
        endpoint = addr
        if isinstance(endpoint, bytes):
            endpoint = endpoint.decode("utf-8")
        try:
            if not self._zap_checked:
                _zap.attach(self)
            self._sock.connect(self._context._namespace_inproc(endpoint))
            self._zap_checked = True
            self._last_endpoint = (
                endpoint.encode() if isinstance(endpoint, str) else endpoint
            )
            return _SocketContext(self, "connect", addr)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def unbind(self, addr: str | bytes) -> None:
        endpoint = addr
        if isinstance(endpoint, bytes):
            endpoint = endpoint.decode("utf-8")
        try:
            return self._sock.unbind(self._context._namespace_inproc(endpoint))
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def disconnect(self, addr: str | bytes) -> None:
        endpoint = addr
        if isinstance(endpoint, bytes):
            endpoint = endpoint.decode("utf-8")
        try:
            return self._sock.disconnect(self._context._namespace_inproc(endpoint))
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    # ── Subscriptions ────────────────────────────────────────────────

    def subscribe(self, topic: bytes | str) -> None:
        try:
            return self._sock.subscribe(
                topic.encode() if isinstance(topic, str) else topic
            )
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def unsubscribe(self, topic: bytes | str) -> None:
        try:
            return self._sock.unsubscribe(
                topic.encode() if isinstance(topic, str) else topic
            )
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def join(self, group: bytes | str) -> None:
        try:
            return self._sock.join(group.encode() if isinstance(group, str) else group)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def leave(self, group: bytes | str) -> None:
        try:
            return self._sock.leave(group.encode() if isinstance(group, str) else group)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    # ── Monitoring ───────────────────────────────────────────────────

    def monitor(self) -> _native.Monitor:
        if not self._zap_checked:
            _zap.attach(self)
        monitor = self._sock.monitor()
        self._zap_checked = True
        return monitor

    def connections(self) -> list[ConnectionInfo]:
        return self._sock.connections()

    def connection_info(self, connection_id: int) -> ConnectionInfo | None:
        return self._sock.connection_info(connection_id)

    # ── Lifecycle ────────────────────────────────────────────────────

    def close(self, linger: int | None = None) -> None:
        if not self._closed:
            self._closed = True
            self._sock.close(linger)

    def __del__(self) -> None:
        self.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: types.TracebackType | None,
    ) -> bool:
        self.close()
        return False


class _SocketMeta(type):
    """Metaclass for Socket that allows checking for async Socket instances."""

    def __instancecheck__(cls, instance: Any) -> bool:
        if type.__instancecheck__(cls, instance):
            return True
        if cls is Socket:
            amod = sys.modules.get("pyomq.asyncio")
            if amod is not None and type.__instancecheck__(amod.Socket, instance):
                return True
        return False


class Socket(_BaseSocket[_native.Socket, "Context[Socket]"], metaclass=_SocketMeta):
    """Synchronous ZMQ socket wrapper."""

    def __init__(self, _sock: _native.Socket, _context: Context) -> None:
        self._sock = _sock
        self._context = _context
        self._closed = False
        self._last_endpoint = b""
        self._pid = os.getpid()
        self._binds = []
        self._connects = []

    def __class_getitem__(cls, item: Any) -> type[Socket]:
        return cls

    @classmethod
    @overload
    def shadow[S: Socket](cls, socket: S) -> S: ...

    @classmethod
    @overload
    def shadow(cls, socket: AsyncSocket) -> _ShadowSocket: ...

    @classmethod
    def shadow(cls, socket):
        from . import asyncio as _zmq_async

        if isinstance(socket, _zmq_async.Socket):
            return _ShadowSocket(socket)
        return socket

    def __repr__(self) -> str:
        st = _TYPE_NAMES.get(self.socket_type, str(self.socket_type))
        return f"<pyomq.Socket(pyomq.{st}) at {id(self):#x}>"

    # ── I/O ──────────────────────────────────────────────────────────

    def send(
        self,
        data: Sendable,
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
        routing_id: int | None = None,
        group: str | None = None,
    ) -> MessageTracker | None:
        try:
            if group is not None:
                if routing_id is not None:
                    raise ValueError("routing_id and group are mutually exclusive")
                return self._sock._send_with_group(data, group, flags, copy, track)
            if routing_id is not None:
                return self._sock._send_with_routing(
                    data, routing_id, flags, copy, track
                )
            return self._sock.send(data, flags, copy, track)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    @overload
    def recv(
        self, flags: int = 0, copy: Literal[True] = True, track: bool = False
    ) -> bytes: ...

    @overload
    def recv(
        self, flags: int = 0, *, copy: Literal[False], track: bool = False
    ) -> Frame: ...

    @overload
    def recv(self, flags: int, copy: Literal[False], track: bool = False) -> Frame: ...

    @overload
    def recv(
        self, flags: int = 0, copy: bool = True, track: bool = False
    ) -> bytes | Frame: ...

    def recv(self, flags=0, copy=True, track=False):
        try:
            if copy:
                return self._sock.recv(flags)
            frame = self._sock.recv_frame(flags)
            if track:
                frame._track_received()
            return frame
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    @overload
    def recv_from(
        self, flags: int = 0, copy: Literal[True] = True
    ) -> tuple[Identity, list[bytes]]: ...

    @overload
    def recv_from(
        self, flags: int = 0, *, copy: Literal[False]
    ) -> tuple[Identity, list[Frame]]: ...

    @overload
    def recv_from(
        self, flags: int, copy: Literal[False]
    ) -> tuple[Identity, list[Frame]]: ...

    @overload
    def recv_from(
        self, flags: int = 0, copy: bool = True
    ) -> tuple[Identity, list[bytes] | list[Frame]]: ...

    def recv_from(self, flags=0, copy=True):
        """Receive (Identity, body frames) on ROUTER/PEER, with an owning peer snapshot.

        Finish any partial recv() before calling this method. Use identity.peer_info
        for authentication and diagnostics, and bytes(identity) for routing bytes.
        """
        try:
            return self._sock.recv_from(flags, copy)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def send_to(
        self,
        identity: Identity,
        parts: Iterable[Sendable],
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
    ) -> MessageTracker | None:
        """Send body frames to the identity's route, which may now belong to a replacement peer."""
        return self.send_multipart([bytes(identity), *parts], flags, copy, track)

    def send_multipart(
        self,
        msg_parts: Iterable[Sendable],
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
        routing_id: int | None = None,
        group: str | None = None,
    ) -> MessageTracker | None:
        if group is not None:
            if routing_id is not None:
                raise ValueError("routing_id and group are mutually exclusive")
            return self._sock._send_multipart_with_group(
                msg_parts, group, flags, copy, track
            )
        try:
            if routing_id is not None:
                return self._sock._send_multipart_with_routing(
                    msg_parts, routing_id, flags, copy, track
                )
            return self._sock.send_multipart(msg_parts, flags, copy, track)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    @overload
    def recv_multipart(
        self, flags: int = 0, copy: Literal[True] = True, track: bool = False
    ) -> list[bytes]: ...

    @overload
    def recv_multipart(
        self, flags: int = 0, *, copy: Literal[False], track: bool = False
    ) -> list[Frame]: ...

    @overload
    def recv_multipart(
        self, flags: int, copy: Literal[False], track: bool = False
    ) -> list[Frame]: ...

    @overload
    def recv_multipart(
        self, flags: int = 0, copy: bool = True, track: bool = False
    ) -> list[bytes] | list[Frame]: ...

    def recv_multipart(self, flags=0, copy=True, track=False):
        try:
            if copy:
                return self._sock.recv_multipart(flags)
            frames = self._sock.recv_multipart_frames(flags)
            if track:
                for frame in frames:
                    frame._track_received()
            return frames
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def recv_into(self, buffer: Any, /, *, nbytes: int = 0, flags: int = 0) -> int:
        try:
            return self._sock.recv_into(buffer, nbytes, flags)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    # ── Serialization helpers ────────────────────────────────────────

    def send_string(self, u: str, flags: int = 0, encoding: str = "utf-8") -> None:
        return cast(None, self.send(u.encode(encoding), flags))

    def recv_string(self, flags: int = 0, encoding: str = "utf-8") -> str:
        return self.recv(flags).decode(encoding)

    def send_json(self, obj: Any, flags: int = 0, **kwargs: Any) -> None:
        return cast(None, self.send(json.dumps(obj, **kwargs).encode("utf-8"), flags))

    def recv_json(self, flags: int = 0, **kwargs: Any) -> Any:
        return json.loads(self.recv(flags), **kwargs)

    def send_pyobj(self, obj: Any, flags: int = 0, protocol: int = -1) -> None:
        return cast(None, self.send(pickle.dumps(obj, protocol), flags))

    def recv_pyobj(self, flags: int = 0) -> Any:
        return pickle.loads(self.recv(flags))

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
    ) -> MessageTracker: ...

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
    ) -> MessageTracker: ...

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
    ) -> MessageTracker | None: ...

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
    def recv_serialized[T](
        self,
        deserialize: Callable[[list[bytes]], T],
        flags: int = 0,
        copy: Literal[True] = True,
    ) -> T: ...

    @overload
    def recv_serialized[T](
        self,
        deserialize: Callable[[list[Frame]], T],
        flags: int = 0,
        *,
        copy: Literal[False],
    ) -> T: ...

    @overload
    def recv_serialized[T](
        self, deserialize: Callable[[list[Frame]], T], flags: int, copy: Literal[False]
    ) -> T: ...

    @overload
    def recv_serialized[T](
        self,
        deserialize: Callable[[list[bytes] | list[Frame]], T],
        flags: int = 0,
        copy: bool = True,
    ) -> T: ...

    def recv_serialized(self, deserialize, flags=0, copy=True):
        frames = self.recv_multipart(flags=flags, copy=copy)
        return deserialize(frames)

    def poll(self, timeout: int | None = None, flags: int = POLLIN) -> int:
        socks: list[Any] = [self._sock]
        t = None if (timeout is None or timeout < 0) else int(timeout)
        ready = _native.wait_ready(
            socks if flags & POLLIN else [], socks if flags & POLLOUT else [], t
        )
        return ready[0][1] if ready else 0


# ── Shadow socket (sync recv bridge over async handle) ──────────────


def _retry_after_wake[T](
    fd: int, try_fn: Callable[[], T | None], more: Callable[[], bool] | None = None
) -> T | None:
    """Retry once the readiness fd of an async socket turned readable.

    All waiters on one socket share this wake, and one wake can stand for
    several messages or free slots. Leave the fd readable while there is
    something to take, so the other waiters look too. ``more`` tells whether
    there is after a success. Without it, there may be.
    """
    result = try_fn()
    if result is not None and (more is None or more()):
        return result
    try:
        os.read(fd, 8)
    except OSError:
        pass
    # The read can also remove a wake that came after the look above, or the
    # only one that close() sends. Put it back, also when the retry raises.
    left = True
    try:
        if result is None:
            result = try_fn()
        left = result is not None and (more is None or more())
        return result
    finally:
        if left:
            try:
                os.write(fd, b"\x01\x00\x00\x00\x00\x00\x00\x00")
            except OSError:
                pass


def _wait_readable(fd: int, seconds: float | None) -> bool:
    """Wait for ``fd``, at most 24 days. ``select()`` only takes fds up to 1023."""
    assert sys.platform != "win32"  # waits on event handles instead
    waiter = _select.poll()
    waiter.register(fd, _select.POLLIN)
    return bool(
        waiter.poll(None if seconds is None else min(seconds * 1000, 2**31 - 1))
    )


def _deadline(flags: int, timeout_ms: int) -> float | None:
    """When a call that would block raises Again. None: never."""
    if flags & NOBLOCK:
        timeout_ms = 0
    return None if timeout_ms < 0 else time.monotonic() + timeout_ms / 1000


def _seconds_left(deadline: float | None) -> float | None:
    """How long to sleep at most. Raises Again once the deadline is over."""
    if deadline is None:
        return None
    left = deadline - time.monotonic()
    if left <= 0:
        raise error.from_native(_native.ZMQError(EAGAIN))
    return min(left, threading.TIMEOUT_MAX)


class _ShadowSocket(_SocketOptionsBase[_native.AsyncSocket, "Context[Socket]"]):
    """Blocking recv bridge over an async socket's native handle.

    Returned by Socket.shadow() when given a pyomq.asyncio.Socket.
    Provides sync recv via the native readiness signal without entering the
    asyncio event loop, matching pyzmq's shadow(underlying) behavior.

    """

    _async_socket: AsyncSocket
    _native: _native.AsyncSocket
    _context: Context
    _closed: bool
    _recv_waiter_pending: bool
    _send_waiter_pending: bool
    _recv_wakeup_event: threading.Event
    _send_wakeup_event: threading.Event

    def __init__(self, async_socket: AsyncSocket) -> None:
        self._async_socket = async_socket
        self._native = async_socket._sock
        self._context = async_socket._context
        self._closed = False
        self._last_endpoint = async_socket._last_endpoint
        if sys.platform == "win32":
            self._recv_waiter_pending = False
            self._send_waiter_pending = False
            self._recv_wakeup_event = async_socket._recv_wakeup_event
            self._send_wakeup_event = async_socket._send_wakeup_event

    @property
    def closed(self) -> bool:
        return self._closed or self._async_socket._closed

    @property
    def context(self) -> Context:
        return self._context

    @property
    def socket_type(self) -> int:
        return self._native.getsockopt(TYPE)

    @property
    def underlying(self) -> Self:
        return self

    @overload
    def getsockopt(self, option: _BytesOption) -> bytes: ...

    @overload
    def getsockopt(self, option: Literal[32]) -> bytes: ...

    @overload
    def getsockopt(
        self,
        option: _IntOption,
    ) -> int: ...

    @overload
    def getsockopt(self, option: int) -> int | bytes | None: ...

    def getsockopt(self, option):
        try:
            return self._native.getsockopt(option)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def setsockopt(self, option: int, value: int | bytes) -> None:
        try:
            return self._native.setsockopt(option, value)
        except _native.ZMQError as e:
            raise error.from_native(e) from None

    def set(self, option: int, value: int | bytes) -> None:
        return self.setsockopt(option, value)

    @overload
    def get(self, option: _BytesOption) -> bytes: ...

    @overload
    def get(self, option: Literal[32]) -> bytes: ...

    @overload
    def get(
        self,
        option: _IntOption,
    ) -> int: ...

    @overload
    def get(self, option: int) -> int | bytes | None: ...

    def get(self, option):
        return self.getsockopt(option)

    if sys.platform == "win32":

        def _register_wakeup_hooks(self) -> None:
            self._async_socket._register_wakeup_hooks()
    else:

        def _register_wakeup_hooks(self) -> None:
            return None

    if sys.platform == "win32":

        def _blocking_recv(self, try_fn: Callable[[], Any], flags: int) -> Any:
            if self._recv_waiter_pending:
                raise RuntimeError(
                    "cannot have more than one pending recv waiter on a shadow socket"
                )
            self._recv_waiter_pending = True
            self._register_wakeup_hooks()
            self._async_socket._set_wakeup_modes(
                recv_mode=_WAKEUP_MODE_SYNC,
            )
            try:
                try:
                    result = try_fn()
                except _native.ZMQError as e:
                    raise error.from_native(e) from None
                if result is not None:
                    return result

                deadline = _deadline(flags, self.rcvtimeo)
                while True:
                    timeout = _seconds_left(deadline)
                    self._recv_wakeup_event.clear()
                    try:
                        result = try_fn()
                    except _native.ZMQError as e:
                        raise error.from_native(e) from None
                    if result is not None:
                        return result
                    self._recv_wakeup_event.wait(timeout)
                    try:
                        result = try_fn()
                    except _native.ZMQError as e:
                        raise error.from_native(e) from None
                    if result is not None:
                        return result
            finally:
                self._recv_waiter_pending = False
                self._async_socket._clear_wakeup_modes(
                    recv_mode=_WAKEUP_MODE_SYNC,
                )
    else:

        def _blocking_recv(self, try_fn: Callable[[], Any], flags: int) -> Any:
            try:
                result = try_fn()
            except _native.ZMQError as e:
                raise error.from_native(e) from None
            if result is not None:
                return result

            deadline = _deadline(flags, self.rcvtimeo)
            _seconds_left(deadline)
            fd = self._native._recv_fd()
            try:
                try:
                    result = try_fn()
                except _native.ZMQError as e:
                    raise error.from_native(e) from None
                if result is not None:
                    return result

                while True:
                    _wait_readable(fd, _seconds_left(deadline))
                    try:
                        result = _retry_after_wake(fd, try_fn)
                    except _native.ZMQError as e:
                        raise error.from_native(e) from None
                    if result is not None:
                        return result
            finally:
                os.close(fd)

    @overload
    def recv_from(
        self, flags: int = 0, copy: Literal[True] = True
    ) -> tuple[Identity, list[bytes]]: ...

    @overload
    def recv_from(
        self, flags: int = 0, *, copy: Literal[False]
    ) -> tuple[Identity, list[Frame]]: ...

    @overload
    def recv_from(
        self, flags: int, copy: Literal[False]
    ) -> tuple[Identity, list[Frame]]: ...

    @overload
    def recv_from(
        self, flags: int = 0, copy: bool = True
    ) -> tuple[Identity, list[bytes] | list[Frame]]: ...

    def recv_from(self, flags=0, copy=True):
        return self._blocking_recv(lambda: self._native._try_recv_from(copy), flags)

    def send_to(
        self,
        identity: Identity,
        parts: Iterable[Sendable],
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
    ) -> MessageTracker | None:
        return self.send_multipart([bytes(identity), *parts], flags, copy, track)

    @overload
    def recv(
        self, flags: int = 0, copy: Literal[True] = True, track: bool = False
    ) -> bytes: ...

    @overload
    def recv(
        self, flags: int = 0, *, copy: Literal[False], track: bool = False
    ) -> Frame: ...

    @overload
    def recv(self, flags: int, copy: Literal[False], track: bool = False) -> Frame: ...

    @overload
    def recv(
        self, flags: int = 0, copy: bool = True, track: bool = False
    ) -> bytes | Frame: ...

    def recv(self, flags=0, copy=True, track=False):
        if copy:
            return self._blocking_recv(self._native._try_recv, flags)
        frame = self._blocking_recv(self._native._try_recv_frame, flags)
        if track:
            frame._track_received()
        return frame

    @overload
    def recv_multipart(
        self, flags: int = 0, copy: Literal[True] = True, track: bool = False
    ) -> list[bytes]: ...

    @overload
    def recv_multipart(
        self, flags: int = 0, *, copy: Literal[False], track: bool = False
    ) -> list[Frame]: ...

    @overload
    def recv_multipart(
        self, flags: int, copy: Literal[False], track: bool = False
    ) -> list[Frame]: ...

    @overload
    def recv_multipart(
        self, flags: int = 0, copy: bool = True, track: bool = False
    ) -> list[bytes] | list[Frame]: ...

    def recv_multipart(self, flags=0, copy=True, track=False):
        if copy:
            return self._blocking_recv(self._native._try_recv_multipart, flags)
        frames = self._blocking_recv(self._native._try_recv_multipart_frames, flags)
        if track:
            for frame in frames:
                frame._track_received()
        return frames

    def send(
        self,
        data: Sendable,
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
        routing_id: int | None = None,
        group: str | None = None,
    ) -> MessageTracker | None:
        if group is not None:
            if routing_id is not None:
                raise ValueError("routing_id and group are mutually exclusive")
            return self._blocking_send(
                lambda: self._native._send_with_group(data, group, flags, copy, track),
                flags,
            )
        if routing_id is None:
            if flags & SNDMORE:
                try:
                    self._native._admit_first_frame(flags)
                except _native.ZMQError as e:
                    raise error.from_native(e) from None
            return self._blocking_send(
                lambda: self._native.send(data, flags, copy, track),
                flags,
                True,
            )
        return self._blocking_send(
            lambda: self._native._send_with_routing(
                data, routing_id, flags, copy, track
            ),
            flags,
        )

    def send_multipart(
        self,
        msg_parts: Iterable[Sendable],
        flags: int = 0,
        copy: bool = True,
        track: bool = False,
        routing_id: int | None = None,
        group: str | None = None,
    ) -> MessageTracker | None:
        if group is not None:
            if routing_id is not None:
                raise ValueError("routing_id and group are mutually exclusive")
            return self._blocking_send(
                lambda: self._native._send_multipart_with_group(
                    msg_parts, group, flags, copy, track
                ),
                flags,
            )
        if routing_id is None:
            return self._blocking_send(
                lambda: self._native.send_multipart(msg_parts, flags, copy, track),
                flags,
            )
        return self._blocking_send(
            lambda: self._native._send_multipart_with_routing(
                msg_parts, routing_id, flags, copy, track
            ),
            flags,
        )

    def _blocking_send(
        self,
        send_fn: Callable[[], MessageTracker | None],
        flags: int = 0,
        restage: bool = False,
    ) -> MessageTracker | None:
        try:
            return send_fn()
        except _native.ZMQError as e:
            if getattr(e, "errno", None) != _errno.EAGAIN:
                raise error.from_native(e) from None
            pending = e._pending_send

        deadline = _deadline(flags, self.sndtimeo)
        try:
            _seconds_left(deadline)
            return self._wait_send(pending, deadline)
        except BaseException:
            pending.cancel(restage)
            raise

    if sys.platform == "win32":

        def _wait_send(
            self, pending: _native.PendingSend, deadline: float | None
        ) -> MessageTracker | None:
            if self._send_waiter_pending:
                raise RuntimeError(
                    "cannot have more than one pending send waiter on a shadow socket"
                )
            self._send_waiter_pending = True
            self._register_wakeup_hooks()
            self._async_socket._set_wakeup_modes(
                send_mode=_WAKEUP_MODE_SYNC,
            )
            try:
                while True:
                    self._send_wakeup_event.clear()
                    try:
                        return pending.retry()
                    except _native.ZMQError as e:
                        if getattr(e, "errno", None) != _errno.EAGAIN:
                            raise error.from_native(e) from None
                    self._send_wakeup_event.wait(_seconds_left(deadline))
            finally:
                self._send_waiter_pending = False
                self._async_socket._clear_wakeup_modes(
                    send_mode=_WAKEUP_MODE_SYNC,
                )
    else:

        def _wait_send(
            self, pending: _native.PendingSend, deadline: float | None
        ) -> MessageTracker | None:
            def try_send() -> tuple[MessageTracker | None] | None:
                try:
                    return (pending.retry(),)
                except _native.ZMQError as e:
                    if getattr(e, "errno", None) != _errno.EAGAIN:
                        raise error.from_native(e) from None
                    return None

            fd = self._native._send_fd()
            try:
                sent = try_send()
                while sent is None:
                    _wait_readable(fd, _seconds_left(deadline))
                    sent = _retry_after_wake(fd, try_send)
                return sent[0]
            finally:
                os.close(fd)

    def close(self, linger: int | None = None) -> None:
        pass


# ── Context wrapper ──────────────────────────────────────────────────

_next_ctx_id: Iterator[int] = itertools.count(1)


class _ContextMeta(type):
    """Context metaclass with per-subclass singleton storage."""

    def __init__(
        cls, name: str, bases: tuple[type[Any], ...], namespace: dict[str, Any]
    ) -> None:
        super().__init__(name, bases, namespace)
        cls._instance_lock = threading.Lock()
        cls._instance = None


class Context[SocketT: _BaseSocket[Any, Any]](metaclass=_ContextMeta):
    """Synchronous ZMQ context."""

    _instance: Context | None
    _instance_lock: threading.Lock
    _ctx: _native.Context | _native.AsyncContext
    _is_shadow: bool
    _closed: bool
    _sockets: weakref.WeakSet[SocketT]
    # The ``term()`` of the owner closes the sockets of its shadows too.
    _owner: Context[Any] | None
    _shadows: weakref.WeakSet[Context[Any]]
    _ctx_id: int
    # Options that new sockets get. ``ctx.linger = 0`` sets one, as in pyzmq.
    sockopts: dict[int, int | bytes]

    @overload
    def __init__(self: Context[Socket], io_threads: int = 1): ...

    @overload
    def __init__(self: Context[Socket], io_threads: Context[Any], /): ...

    @overload
    def __init__(self: Context[Socket], *, shadow: Context[Any] | int): ...

    def __init__(
        self,
        io_threads: int | Context[Any] = 1,
        shadow: Context[Any] | int = 0,
        *,
        _shadow_ctx: Context[Any] | None = None,
    ) -> None:
        if isinstance(io_threads, Context):
            if shadow != 0 or _shadow_ctx is not None:
                raise TypeError("shadow context specified more than once")
            shadow = io_threads
            io_threads = 1
        if shadow != 0:
            if _shadow_ctx is not None:
                raise TypeError("shadow context specified more than once")
            if not isinstance(shadow, Context):
                raise TypeError("shadow must be a pyomq Context")
            _shadow_ctx = shadow
        if _shadow_ctx is not None:
            if isinstance(_shadow_ctx._ctx, _native.AsyncContext):
                self._ctx = _native.Context.shadow_async(_shadow_ctx._ctx)
            else:
                self._ctx = _shadow_ctx._ctx
            self._is_shadow = True
        else:
            self._ctx = _native.Context(io_threads)
            self._is_shadow = False
        self._init_state(_shadow_ctx)

    def _init_state(self, shadow: Context[Any] | None = None) -> None:
        self._closed = False
        self._sockets = weakref.WeakSet()
        self._shadows = weakref.WeakSet()
        self._owner = (shadow._owner or shadow) if shadow is not None else None
        if self._owner is not None:
            self._owner._shadows.add(self)
        self._ctx_id = shadow._ctx_id if shadow is not None else next(_next_ctx_id)
        self.sockopts = {}

    def _namespace_inproc[T: (str, bytes)](self, endpoint: T) -> T:
        # `inproc://` names are scoped by the native context core. Keep the
        # user endpoint unchanged so LAST_ENDPOINT and errors match input.
        return endpoint

    @property
    def closed(self) -> bool:
        return self._closed

    @overload
    def socket(
        self, socket_type: int, socket_class: None = None, **kwargs: Any
    ) -> SocketT: ...

    @overload
    def socket[S: _BaseSocket[Any, Any]](
        self, socket_type: int, socket_class: type[S], **kwargs: Any
    ) -> S: ...

    def socket(self, socket_type, socket_class=None, **kwargs):
        s = self._new_socket(socket_type, socket_class)
        for option, value in self.sockopts.items():
            # Some options do not fit every socket type.
            with contextlib.suppress(error.ZMQError):
                s.setsockopt(option, value)
        self._sockets.add(s)
        if _zap._active:
            _zap.attach(s, first_use=False)
        return s

    def _new_socket(self, socket_type, socket_class):
        native = cast(_native.Context, self._ctx).socket(socket_type)
        cls = socket_class or Socket
        s = cast(Any, object.__new__(cls))
        s._sock = native
        s._context = self
        s._closed = False
        s._last_endpoint = b""
        s._pid = os.getpid()
        return s

    def setsockopt(self, option: int, value: int | bytes) -> None:
        """Set an option for the sockets that this context creates from now on."""
        self.sockopts[option] = value

    def getsockopt(self, option: int) -> int | bytes:
        """What ``setsockopt()`` has set. ``KeyError`` if nothing."""
        return self.sockopts[option]

    def __setattr__(self, name: str, value: Any) -> None:
        option = _OPTION_NAMES.get(name)
        if option is None:
            super().__setattr__(name, value)
        else:
            self.sockopts[option] = value

    def __getattr__(self, name: str) -> Any:
        option = _OPTION_NAMES.get(name)
        if option is None or option not in self.sockopts:
            kind = type(self).__name__
            raise AttributeError(f"{kind!r} object has no attribute {name!r}")
        return self.sockopts[option]

    @classmethod
    def shadow(cls, address: Context[Any] | int) -> Self:
        context_class = cast(Any, cls)
        if isinstance(address, Context):
            return context_class(_shadow_ctx=address)
        if isinstance(address, int):
            return context_class(_shadow_ctx=cls.instance())
        raise TypeError(f"expected Context or int, got {type(address).__name__}")

    def share_key(self) -> int:
        """Return the opaque native context-core key for this process."""
        return int(self._ctx.share_key())

    @classmethod
    def from_share_key(cls, key: int) -> Self:
        """Create a Context wrapper for an existing native context core."""
        obj = object.__new__(cls)
        obj._ctx = _native.Context.from_share_key(key)
        obj._is_shadow = True
        obj._init_state()
        return obj

    @classmethod
    def instance(cls, io_threads: int = 1) -> Self:
        with cls._instance_lock:
            if cls._instance is None or cls._instance._closed:
                cls._instance = cast(Any, cls)(io_threads)
            return cast(Self, cls._instance)

    def term(self) -> None:
        """Close the sockets and wait until all closed ones have sent their messages.

        ``LINGER`` limits that. If a signal handler raises, this can be called
        again.
        """
        for ctx in (*self._shadows, self):
            ctx._close_sockets()
        if not self._is_shadow:
            self._ctx.term()

    def destroy(self, linger: int | None = None) -> None:
        """``term()`` with another ``LINGER`` for the sockets that are open."""
        for ctx in (*self._shadows, self):
            for s in list(ctx._sockets):
                if not s.closed:
                    if linger is not None:
                        s.setsockopt(LINGER, linger)
                    s.close()
        self.term()

    def _close_sockets(self) -> None:
        self._closed = True
        for s in list(self._sockets):
            if not s.closed:
                s.close()
        self._sockets.clear()
        if not self._is_shadow:
            _zap.forget(self)

    def __del__(self) -> None:
        # The native context waits in the background for what the sockets send.
        if not self._closed:
            self._close_sockets()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: types.TracebackType | None,
    ) -> bool:
        self.term()
        return False


# ── Poller ───────────────────────────────────────────────────────────


class _PollerBase[S: _BaseSocket[Any, Any]]:
    """What a poller watches: sockets, and on Unix descriptors.

    A descriptor is an ``int`` or an object with ``fileno()``. Its events come
    with the ``int``, as in pyzmq. The types only tell of sockets, for the sake
    of the programs that watch nothing else.
    """

    # By socket ID or ~descriptor, as ``_native.wait_ready()`` returns them.
    _sockets: dict[int, tuple[S | int, int]]
    # The objects of descriptors, which lose their number when they close.
    _files: dict[int, SupportsFileno]
    # What ``_interest()`` found, until something changes.
    _wanted: tuple[list[Any], list[Any], list[tuple[int, int]]] | None

    def __init__(self) -> None:
        self._sockets = {}
        self._files = {}
        self._wanted = None

    def _key(self, socket: S | int | SupportsFileno) -> int:
        if isinstance(socket, int):
            return ~socket
        native = getattr(socket, "_sock", None)
        if native is not None:
            return native.socket_id()
        file = cast(SupportsFileno, socket)
        known = (key for key, seen in self._files.items() if seen is file)
        key = next(known, None)
        return ~file.fileno() if key is None else key

    def __contains__(self, socket: S | int | SupportsFileno) -> bool:
        return self._key(socket) in self._sockets

    def register(
        self, socket: S | int | SupportsFileno, flags: int = POLLIN | POLLOUT
    ) -> None:
        """Watch a socket or descriptor, or change its flags. 0 removes it."""
        key = self._key(socket)
        self._wanted = None
        if not flags:
            self._sockets.pop(key, None)
            self._files.pop(key, None)
            return
        if key >= 0:
            self._sockets[key] = (socket, flags)  # type: ignore[ty:invalid-assignment]
            return
        self._sockets[key] = (~key, flags)
        if not isinstance(socket, int):
            self._files[key] = cast(SupportsFileno, socket)

    def unregister(self, socket: S | int | SupportsFileno) -> None:
        """Raises ``KeyError`` if the socket is not registered."""
        key = self._key(socket)
        self._wanted = None
        del self._sockets[key]
        self._files.pop(key, None)

    def modify(
        self, socket: S | int | SupportsFileno, flags: int = POLLIN | POLLOUT
    ) -> None:
        self.register(socket, flags)

    @property
    def sockets(self) -> list[tuple[S, int]]:
        return [(cast(S, socket), flags) for socket, flags in self._sockets.values()]

    def _interest(self) -> tuple[list[Any], list[Any], list[tuple[int, int]]]:
        """The sockets to receive from, those to send to, and the descriptors."""
        if self._wanted is not None:
            return self._wanted
        pollin: list[Any] = []
        pollout: list[Any] = []
        fds: list[tuple[int, int]] = []
        for socket, flags in self._sockets.values():
            if isinstance(socket, int):
                fds.append((socket, flags))
                continue
            if flags & POLLIN:
                pollin.append(socket._sock)
            if flags & POLLOUT:
                pollout.append(socket._sock)
        self._wanted = pollin, pollout, fds
        return self._wanted

    def _results(self, ready: list[tuple[int, int]]) -> list[tuple[S, int]]:
        if not ready:
            return []
        events = dict(ready)
        return [
            (cast(S, socket), seen)
            for key, (socket, flags) in self._sockets.items()
            if (seen := events.get(key, 0) & (flags | POLLERR))
        ]


class Poller(_PollerBase[Socket]):
    """Synchronous poller for ZMQ sockets."""

    def poll(self, timeout: int | None = None) -> list[tuple[Socket, int]]:
        if not self._sockets:
            time.sleep(max(timeout or 0, 0) / 1000)
            return []
        pollin, pollout, fds = self._interest()
        t = None if (timeout is None or timeout < 0) else int(timeout)
        return self._results(_native.wait_ready(pollin, pollout, t, None, fds))


# ── select ──────────────────────────────────────────────────────────


def select(
    rlist: Iterable[Socket],
    wlist: Iterable[Socket],
    xlist: Iterable[Socket],
    timeout: float | None = None,
) -> tuple[list[Socket], list[Socket], list[Socket]]:
    if timeout is not None:
        timeout_ms = int(timeout * 1000)
    else:
        timeout_ms = None
    p = Poller()
    flags = dict.fromkeys(rlist, POLLIN)
    for s in wlist:
        flags[s] = flags.get(s, 0) | POLLOUT
    for s, wanted in flags.items():
        p.register(s, wanted)
    evts = p.poll(timeout_ms)
    rready: list[Socket] = []
    wready: list[Socket] = []
    xready: list[Socket] = []
    for sock, mask in evts:
        if mask & POLLIN:
            rready.append(sock)
        if mask & POLLOUT:
            wready.append(sock)
    return rready, wready, xready


# ── proxy ────────────────────────────────────────────────────────────


def proxy(frontend: Socket, backend: Socket, capture: Socket | None = None) -> None:
    _native.native_proxy(
        frontend._sock,
        backend._sock,
        capture._sock if capture is not None else None,
    )


def proxy_steerable(
    frontend: Socket,
    backend: Socket,
    capture: Socket | None = None,
    control: Socket | None = None,
) -> None:
    _native.native_proxy(
        frontend._sock,
        backend._sock,
        capture._sock if capture is not None else None,
        control._sock if control is not None else None,
    )


def device(device_type: int, frontend: Socket, backend: Socket) -> None:
    proxy(frontend, backend)


from .zmqstream import ZMQStream

__all__ = [  # noqa: RUF022
    "AuthCallback",
    "CurveAuth",
    "PlainAuth",
    "FutureResult",
    "Sendable",
    "ConnectionInfo",
    "MonitorEvent",
    "Context",
    "Socket",
    "Poller",
    "ZMQStream",
    "ZMQBaseError",
    "ZMQError",
    "ZMQBindError",
    "ZMQVersionError",
    "Again",
    "ContextTerminated",
    "InterruptedSystemCall",
    "backend_name",
    "version",
    "proxy",
    "proxy_steerable",
    "device",
    "strerror",
    "has",
    "select",
    "error",
    # socket types
    "PAIR",
    "PUB",
    "SUB",
    "REQ",
    "REP",
    "DEALER",
    "ROUTER",
    "PULL",
    "PUSH",
    "XPUB",
    "XSUB",
    "STREAM",
    # draft socket types
    "SERVER",
    "CLIENT",
    "RADIO",
    "DISH",
    "GATHER",
    "SCATTER",
    "PEER",
    "CHANNEL",
    # options
    "AFFINITY",
    "IDENTITY",
    "ROUTING_ID",
    "SUBSCRIBE",
    "UNSUBSCRIBE",
    "RCVMORE",
    "TYPE",
    "LINGER",
    "RECONNECT_IVL",
    "RECONNECT_IVL_MAX",
    "BACKLOG",
    "MAXMSGSIZE",
    "SNDHWM",
    "RCVHWM",
    "RCVTIMEO",
    "SNDTIMEO",
    "ROUTER_MANDATORY",
    "IMMEDIATE",
    "IPV6",
    "HEARTBEAT_IVL",
    "HEARTBEAT_TTL",
    "HEARTBEAT_TIMEOUT",
    "HANDSHAKE_IVL",
    "CONFLATE",
    "TCP_KEEPALIVE",
    "TCP_KEEPALIVE_IDLE",
    "TCP_KEEPALIVE_CNT",
    "TCP_KEEPALIVE_INTVL",
    "SNDMORE",
    "NOBLOCK",
    "DONTWAIT",
    "CURVE_SERVER",
    "CURVE_PUBLICKEY",
    "CURVE_SECRETKEY",
    "CURVE_SERVERKEY",
    "OMQ_QUIC_CERT_PEM",
    "OMQ_QUIC_KEY_PEM",
    "OMQ_QUIC_TRUST_PEM",
    "OMQ_QUIC_SERVER_NAME",
    "OMQ_QUIC_TRUST_SYSTEM",
    "OMQ_QUIC_STREAM_WINDOW",
    "OMQ_QUIC_MAX_READY_PEERS",
    "OMQ_MAX_MESSAGE_PARTS",
    "OMQ_MAX_PEER_SUBSCRIPTIONS",
    "OMQ_ON_MUTE",
    "OMQ_COMPRESSION_LEVEL",
    "OMQ_COMPRESSION_DICT",
    "OMQ_COMPRESSION_AUTO_TRAIN",
    "OMQ_ON_MUTE_BLOCK",
    "OMQ_ON_MUTE_DROP_NEWEST",
    "OMQ_ON_MUTE_DROP_OLDEST",
    # poll / compat constants
    "POLLIN",
    "POLLOUT",
    "POLLERR",
    "POLLPRI",
    "HWM",
    # additional compat constants
    "LAST_ENDPOINT",
    "FD",
    "EVENTS",
    "MECHANISM",
    "SNDBUF",
    "RCVBUF",
    "RATE",
    "CONNECT_TIMEOUT",
    "XPUB_VERBOSE",
    "XPUB_VERBOSER",
    "PROBE_ROUTER",
    "REQ_CORRELATE",
    "REQ_RELAXED",
    "ROUTER_HANDOVER",
    "IPV4ONLY",
    "TCP_ACCEPT_FILTER",
    "TCP_MAXRT",
    "MULTICAST_HOPS",
    "RECOVERY_IVL",
    "RECONNECT_STOP",
    "PLAIN_SERVER",
    "PLAIN_USERNAME",
    "PLAIN_PASSWORD",
    "ZAP_DOMAIN",
    # device types
    "FORWARDER",
    "QUEUE",
    "STREAMER",
    # security mechanism constants
    "NULL",
    "PLAIN",
    "CURVE",
    # version
    "__version__",
    "zmq_version_info",
    "zmq_version",
    "pyomq_version",
    "pyomq_version_info",
    # errno constants
    "EFSM",
    "ENOCOMPATPROTO",
    "ETERM",
    "EMTHREAD",
    "ENOTSOCK",
    "EPROTONOSUPPORT",
    "ENOBUFS",
    "ENETDOWN",
    "ECONNREFUSED",
    "EINPROGRESS",
    "EAGAIN",
    "ENOTSUP",
    "EINVAL",
    "EFAULT",
    "ENOMEM",
    "ENODEV",
    "EMSGSIZE",
    "EAFNOSUPPORT",
    "ENETUNREACH",
    "ECONNABORTED",
    "ECONNRESET",
    "ENOTCONN",
    "ETIMEDOUT",
    "EHOSTUNREACH",
    "ENETRESET",
    "EADDRINUSE",
    "EADDRNOTAVAIL",
    # pyzmq compat types
    "NotDone",
    "MessageTracker",
    "Message",
    "Frame",
    # extra constants
    "COPY_THRESHOLD",
    # curve
    "curve_keypair",
    "curve_public",
    "PeerInfo",
    "Identity",
    "PeerAuthentication",
    "PeerDiagnostics",
]


# ── ZMQError errno patch ────────────────────────────────────────────
# pyzmq supports ZMQError(errno, msg) which sets .errno on the instance.
# The native _native.ZMQError doesn't. Patch __init__ so ipykernel's
# mock-based tests and heartbeat code can construct ZMQError(errno, msg).
_orig_zmqerror_init = cast(Callable[..., None], _native.ZMQError.__init__)


def _zmqerror_init(
    self: ZMQError, errno: int | str | None = None, msg: str | None = None
) -> None:
    if isinstance(errno, str):
        if msg is not None:
            raise TypeError("message specified twice")
        msg, errno = errno, None
    elif errno is not None and not isinstance(errno, int):
        raise TypeError("errno must be an integer or None")
    if msg is not None and not isinstance(msg, str):
        raise TypeError("msg must be a string or None")
    self.errno = errno
    self.strerror = (
        msg if msg is not None else (strerror(errno) if errno is not None else "")
    )
    _orig_zmqerror_init(self, self.strerror)


_native.ZMQError.__init__ = _zmqerror_init
