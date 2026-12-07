//! Multi-row fan charts: one panel row per peer count.

use std::collections::BTreeMap;

use super::common::{
    C_LIBZMQ, C_LIBZMQ_2T, C_OMQ_1T, C_OMQ_2T, COMPARISON_SIZES, ChartSpec, CpuColumns, CpuData,
    FairnessMap, Impl, ThroughputRow, ValMap, draw_multirow_throughput, load_fairness, load_tput,
    merge_cpu_data, out_dir,
};

const FANIO_IMPLS: &[Impl] = &[
    Impl {
        key: "libzmq",
        label: "libzmq",
        threads: "1 IO",
        color: C_LIBZMQ,
    },
    Impl {
        key: "libzmq-2t",
        label: "libzmq",
        threads: "2 IO",
        color: C_LIBZMQ_2T,
    },
    Impl {
        key: "omq-tokio-1t",
        label: "omq",
        threads: "1 IO",
        color: C_OMQ_1T,
    },
    Impl {
        key: "omq-tokio-2t",
        label: "omq",
        threads: "2 IO",
        color: C_OMQ_2T,
    },
];

/// One TCP fan chart.
struct FanChart<'a> {
    /// JSONL `kind`.
    kind: &'a str,
    /// Output path under `doc/charts`.
    path: &'a str,
    title: &'a str,
    peer_counts: &'a [u64],
    snd_label: &'a str,
    rcv_label: &'a str,
}

/// Panel row title.
fn peers_label(peers: u64) -> String {
    if peers == 1 {
        "1 peer".to_owned()
    } else {
        format!("{peers} peers")
    }
}

fn generate_fan_chart(chart: &FanChart<'_>) {
    #[expect(clippy::type_complexity)]
    let mut panel_data: Vec<(u64, ValMap, ValMap, BTreeMap<String, CpuData>, FairnessMap)> =
        Vec::new();

    for &peers in chart.peer_counts {
        let (tput, msgs, cpu) = load_tput(chart.kind, "tcp", Some(peers), FANIO_IMPLS);
        let fair = load_fairness(chart.kind, "tcp", Some(peers), FANIO_IMPLS);

        if !tput.is_empty() {
            panel_data.push((peers, tput, msgs, cpu, fair));
        }
    }

    if panel_data.is_empty() {
        return;
    }

    let merged_cpu = merge_cpu_data(panel_data.iter().map(|(_, _, _, cpu, _)| cpu));
    let rows: Vec<ThroughputRow<'_>> = panel_data
        .iter()
        .map(|(peers, tput, msgs, _, fair)| ThroughputRow {
            peers: *peers,
            tput,
            msgs,
            fairness: Some(fair),
        })
        .collect();

    let out = out_dir().join(chart.path);
    std::fs::create_dir_all(out.parent().expect("chart directory")).ok();
    let spec = ChartSpec {
        out_path: &out,
        title: chart.title,
        sizes: COMPARISON_SIZES,
        impls: FANIO_IMPLS,
    };
    let columns = CpuColumns {
        cpu: &merged_cpu,
        snd_label: chart.snd_label,
        rcv_label: chart.rcv_label,
    };

    draw_multirow_throughput(
        &spec,
        &rows,
        &columns,
        &peers_label,
        super::common::detect_hardware().as_deref(),
    )
    .expect("draw fan chart");

    eprintln!("Written: {}", out.display());
}

/// PUSH fan-out and fan-in charts.
pub(crate) fn generate() {
    for (kind, path, title) in [
        (
            "fan_out",
            "pushpull/fanout/tcp.svg",
            "PUSH fan-out, TCP loopback, 2-process",
        ),
        (
            "fan_in",
            "pushpull/fanin/tcp.svg",
            "PUSH fan-in, TCP loopback, 2-process",
        ),
    ] {
        generate_fan_chart(&FanChart {
            kind,
            path,
            title,
            peer_counts: &[4, 32],
            snd_label: "push CPU%",
            rcv_label: "pull CPU%",
        });
    }
}

/// PEER fan-out chart: one PEER sends to N PEERs in turn.
pub(crate) fn generate_peer() {
    generate_fan_chart(&FanChart {
        kind: "peer_fan_out",
        path: "peer/tcp.svg",
        title: "PEER fan-out, TCP loopback, 2-process",
        peer_counts: &[1, 4, 32],
        snd_label: "send CPU%",
        rcv_label: "recv CPU%",
    });
}

#[cfg(test)]
mod tests;
