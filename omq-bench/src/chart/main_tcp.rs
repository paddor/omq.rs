use super::common::{
    C_MONOCOQUE, C_OMQ_MT, ChartSpec, CpuColumns, DualPanelStyle, Impl, LatencyLayout,
    draw_latency_single_panel, draw_throughput_dual_panel, load_latency, load_tput, out_dir,
    series,
};

const TPUT_SIZES: &[u64] = &[
    16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 262_144, 4_194_304, 8_388_608,
];

const PUBSUB_SIZES: &[u64] = &[16, 64, 256, 1024, 4096, 16384];
const LAT_SIZES: &[u64] = &[16, 64, 256, 1024, 4096];

const PUSHPULL_IMPLS: &[Impl] = &[
    series::LIBZMQ,
    series::OMQ_TOKIO_1T,
    series::OMQ_TOKIO_CT,
    Impl {
        key: "omq-tokio-mt",
        label: "omq",
        threads: "",
        color: C_OMQ_MT,
    },
    series::TMQ,
    series::R0Z_ASYNC,
    series::MONOCOQUE_TOKIO_CT_EAGER,
    // Write coalescing holds messages until 64 KiB, the HWM or `flush()`.
    Impl {
        key: "monocoque-tokio-ct",
        label: "monocoque (manual flush)",
        threads: "CT",
        color: C_MONOCOQUE,
    },
    series::ZMQ_RS,
    series::RZMQ_IOURING,
];

const REQREP_IMPLS: &[Impl] = &[
    series::LIBZMQ,
    series::OMQ_TOKIO_1T,
    series::OMQ_TOKIO_1T_SPIN50,
    series::OMQ_TOKIO_CT,
    series::TMQ,
    series::R0Z_ASYNC,
    series::MONOCOQUE_TOKIO_CT,
    series::ZMQ_RS,
    series::RZMQ_IOURING,
];

const PUBSUB_IMPLS: &[Impl] = &[
    series::LIBZMQ,
    series::LIBZMQ_2T,
    series::OMQ_TOKIO_1T,
    series::OMQ_TOKIO_2T,
    series::TMQ,
    series::R0Z_ASYNC,
    Impl {
        key: "monocoque-tokio-ct",
        label: "monocoque",
        threads: "CT + 1 worker",
        color: C_MONOCOQUE,
    },
    series::ZMQ_RS,
    series::RZMQ_IOURING,
];

pub(crate) fn generate() {
    let dir = out_dir();

    // PUSH/PULL
    let (tput, msgs, cpu) = load_tput("throughput", "tcp", None, PUSHPULL_IMPLS);
    if !tput.is_empty() {
        let out = dir.join("main_pushpull_tcp.svg");
        let spec = ChartSpec {
            out_path: &out,
            title: "PUSH/PULL throughput, TCP loopback, 2-process",
            sizes: TPUT_SIZES,
            impls: PUSHPULL_IMPLS,
        };
        let columns = CpuColumns {
            cpu: &cpu,
            snd_label: "snd CPU%",
            rcv_label: "rcv CPU%",
        };
        let style = DualPanelStyle::FIXED_2M_MSGS_WITH_VERSIONS;
        draw_throughput_dual_panel(&spec, &tput, &msgs, &columns, style)
            .expect("draw pushpull chart");
        eprintln!("Written: {}", out.display());
    }

    // PUB/SUB (32 peers)
    let (tput, msgs, cpu) = load_tput("pub_sub", "tcp", Some(32), PUBSUB_IMPLS);
    if !tput.is_empty() {
        let out = dir.join("main_pubsub_tcp.svg");
        let spec = ChartSpec {
            out_path: &out,
            title: "PUB/SUB throughput (32 peers), TCP loopback, 2-process",
            sizes: PUBSUB_SIZES,
            impls: PUBSUB_IMPLS,
        };
        let columns = CpuColumns {
            cpu: &cpu,
            snd_label: "snd CPU%",
            rcv_label: "",
        };
        draw_throughput_dual_panel(&spec, &tput, &msgs, &columns, DualPanelStyle::WITH_VERSIONS)
            .expect("draw pubsub chart");
        eprintln!("Written: {}", out.display());
    }

    // REQ/REP latency
    let (lat, cpu) = load_latency("tcp", LAT_SIZES, REQREP_IMPLS);
    if !lat.is_empty() {
        let out = dir.join("main_reqrep_tcp.svg");
        let spec = ChartSpec {
            out_path: &out,
            title: "REQ/REP latency, TCP loopback, 2-process",
            sizes: LAT_SIZES,
            impls: REQREP_IMPLS,
        };
        let layout = LatencyLayout::up_to_250us_with_versions();
        draw_latency_single_panel(&spec, &lat, &cpu, layout).expect("draw reqrep chart");
        eprintln!("Written: {}", out.display());
    }
}
