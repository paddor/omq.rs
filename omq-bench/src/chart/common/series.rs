//! Chart series that several charts plot.

use super::{
    C_LIBZMQ, C_LIBZMQ_2T, C_MONOCOQUE, C_MONOCOQUE_EAGER, C_OMQ_1T, C_OMQ_2T, C_OMQ_CT,
    C_OMQ_SPIN, C_R0Z, C_RZMQ_IOURING, C_TMQ, C_ZMQRS, Impl,
};

pub(crate) const LIBZMQ: Impl = Impl {
    key: "libzmq",
    label: "libzmq",
    threads: "1 IO",
    color: C_LIBZMQ,
};

pub(crate) const LIBZMQ_2T: Impl = Impl {
    key: "libzmq-2t",
    label: "libzmq",
    threads: "2 IO",
    color: C_LIBZMQ_2T,
};

pub(crate) const LIBZMQ_2_UT: Impl = Impl {
    key: "libzmq",
    label: "libzmq",
    threads: "2 UT",
    color: C_LIBZMQ,
};

pub(crate) const MONOCOQUE_TOKIO_CT: Impl = Impl {
    key: "monocoque-tokio-ct",
    label: "monocoque",
    threads: "CT",
    color: C_MONOCOQUE,
};

/// Library defaults: every send writes at once.
pub(crate) const MONOCOQUE_TOKIO_CT_EAGER: Impl = Impl {
    key: "monocoque-tokio-ct-eager",
    label: "monocoque",
    threads: "CT",
    color: C_MONOCOQUE_EAGER,
};

pub(crate) const OMQ_TOKIO_1T: Impl = Impl {
    key: "omq-tokio-1t",
    label: "omq",
    threads: "1 IO",
    color: C_OMQ_1T,
};

pub(crate) const OMQ_TOKIO_1T_SPIN50: Impl = Impl {
    key: "omq-tokio-1t-spin50",
    label: "omq (50 \u{3bc}s spin)",
    threads: "1 IO",
    color: C_OMQ_SPIN,
};

pub(crate) const OMQ_TOKIO_2T: Impl = Impl {
    key: "omq-tokio-2t",
    label: "omq",
    threads: "2 IO",
    color: C_OMQ_2T,
};

pub(crate) const OMQ_TOKIO_CT: Impl = Impl {
    key: "omq-tokio-ct",
    label: "omq",
    threads: "CT",
    color: C_OMQ_CT,
};

pub(crate) const R0Z_ASYNC: Impl = Impl {
    key: "r0z-async",
    label: "r0z-async",
    threads: "1 IO",
    color: C_R0Z,
};

pub(crate) const RZMQ_IOURING: Impl = Impl {
    key: "rzmq-iouring",
    label: "rzmq-iouring",
    threads: "",
    color: C_RZMQ_IOURING,
};

pub(crate) const TMQ: Impl = Impl {
    key: "tmq",
    label: "tmq",
    threads: "1 IO",
    color: C_TMQ,
};

pub(crate) const ZMQ_RS: Impl = Impl {
    key: "zmq.rs",
    label: "zmq.rs",
    threads: "",
    color: C_ZMQRS,
};
