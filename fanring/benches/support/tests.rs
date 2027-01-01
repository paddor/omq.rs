use std::path::Path;

use core_affinity::CoreId;

use super::adapters::{BenchReceiver, BenchSender};
use super::affinity::sibling_major;
use super::options::Mode;
use super::results::result_path;

fn six_smt_cores() -> Vec<Vec<CoreId>> {
    (0..6)
        .map(|id| vec![CoreId { id }, CoreId { id: id + 6 }])
        .collect()
}

#[test]
fn sibling_major_uses_each_physical_core_before_smt_siblings() {
    let ids = sibling_major(&six_smt_cores())
        .into_iter()
        .map(|core| core.id)
        .collect::<Vec<_>>();

    assert_eq!(ids, (0..12).collect::<Vec<_>>());
}

#[test]
fn result_path_uses_topology_file_in_implementation_directory() {
    assert_eq!(
        result_path(
            Path::new("/cache/fanring"),
            "crossfire-mpmc",
            "throughput-mpmc.jsonl"
        ),
        Path::new("/cache/fanring/crossfire/throughput-mpmc.jsonl")
    );
}

#[test]
fn mode_names_select_modes_and_unset_means_try() {
    assert_eq!(Mode::parse(None), Mode::Try);
    assert_eq!(Mode::parse(Some("try")), Mode::Try);
    assert_eq!(Mode::parse(Some("blocking")), Mode::Blocking);
    assert_eq!(Mode::parse(Some("async")), Mode::Async);
    for mode in [Mode::Try, Mode::Blocking, Mode::Async] {
        assert_eq!(Mode::parse(Some(mode.label())), mode);
    }
}

#[test]
#[should_panic(expected = "invalid benchmark mode")]
fn unknown_mode_name_panics() {
    Mode::parse(Some("spin"));
}

#[test]
fn async_mode_runs_only_fanring_and_blocking_skips_concurrent_queue() {
    assert!(Mode::Async.supports("fanring"));
    assert!(Mode::Async.supports("fanring-coordinated"));
    assert!(!Mode::Async.supports("crossfire"));
    assert!(Mode::Blocking.supports("crossfire"));
    assert!(!Mode::Blocking.supports("concurrent-queue"));
    assert!(Mode::Try.supports("concurrent-queue"));
}

#[cfg(feature = "async")]
#[test]
fn async_adapters_send_and_receive_through_futures() {
    use super::adapters::{AsyncReceiver, AsyncSender};

    let (tx, rx) = fanring::mpsc::channel::<u64>(4);
    let mut tx = AsyncSender(tx);
    let mut rx = AsyncReceiver(rx);
    assert!(tx.send(7));
    assert_eq!(rx.recv(), Some(7));
    drop(tx);
    assert_eq!(rx.recv(), None);
}
