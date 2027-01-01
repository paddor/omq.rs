use std::collections::{HashMap, HashSet};
use std::path::Path;

use crate::bench::{self, Request, Sampling};
use crate::cells::{self, Bench, Cell};
use crate::options::Options;
use crate::quiet::{is_build_process, parent_pid};
use crate::thresholds::{self, Source, Thresholds, Verdict};

fn cell(name: &str) -> Cell {
    cells::cells(false)
        .into_iter()
        .find(|cell| cell.name == name)
        .unwrap_or_else(|| panic!("no cell {name}"))
}

#[test]
fn cell_names_are_unique_threshold_keys() {
    let cells = cells::cells(false);
    let names: HashSet<&str> = cells.iter().map(|cell| cell.name.as_str()).collect();
    assert_eq!(names.len(), cells.len());
    assert!(names.contains("mpsc_try.deferred_u64_4p_items_s"));
    assert!(names.contains("mpsc_blocking.coordinated_bytes256_4p_items_s"));
    assert!(names.contains("mpsc_async.deferred_u64_2p_items_s"));
    assert!(names.contains("mpsc_async.coordinated_u64_4p_items_s"));
    assert!(names.contains("mpmc_blocking.coordinated_u64_4p2c_items_s"));
    assert!(names.contains("wake.mpmc_send_p50_us"));
    assert!(names.contains("yring.bytes128_batch64_items_s"));
}

#[test]
fn smoke_cells_are_a_subset_of_the_full_gate() {
    let full = cells::cells(false);
    for cell in cells::cells(true) {
        assert!(full.contains(&cell), "{}", cell.name);
    }
}

#[test]
fn case_selects_cells_by_name_prefix() {
    let selected = cells::select(cells::cells(false), Some("mpsc_try.coordinated"));
    assert_eq!(selected.len(), 4);
    assert!(
        selected
            .iter()
            .all(|cell| cell.implementation == "fanring-coordinated")
    );
    assert!(cells::select(cells::cells(false), Some("nope")).is_empty());
}

#[test]
fn both_policies_of_a_configuration_share_one_run() {
    let cells = cells::cells(false);
    let groups = cells::by_run(&cells);
    assert_eq!(groups.len(), 17);
    for (run, group) in &groups {
        assert!(group.iter().all(|cell| cell.run == *run));
    }
    let implementations = |bench| -> Vec<Vec<&str>> {
        groups
            .iter()
            .filter(|(run, _)| run.bench == bench)
            .map(|(_, group)| group.iter().map(|cell| cell.implementation).collect())
            .collect()
    };
    assert_eq!(
        implementations(Bench::Mpsc)[0],
        ["fanring", "fanring-coordinated"]
    );
    assert_eq!(implementations(Bench::Wake)[0].len(), 4);
    let yring = implementations(Bench::Spsc);
    assert_eq!(yring.len(), 4);
    assert!(
        yring
            .iter()
            .all(|group| group == &["yring (batch=1)", "yring (batch=64)"])
    );
}

#[test]
fn smoke_gate_covers_both_crates_and_async_receives() {
    let names: Vec<String> = cells::cells(true)
        .into_iter()
        .map(|cell| cell.name)
        .collect();
    let has = |name: &str| names.iter().any(|known| known == name);
    assert!(has("mpsc_try.deferred_u64_4p_items_s"));
    assert!(has("mpsc_async.deferred_u64_4p_items_s"));
    assert!(has("wake.mpsc_recv_p50_us"));
    assert!(has("yring.u64_batch1_items_s"));
    assert!(!has("yring.bytes64_batch1_items_s"));
}

#[test]
fn options_parse_flags_and_reject_bad_input() {
    let parse = |args: &[&str]| Options::parse(args.iter().map(ToString::to_string));
    let options = parse(&[
        "--case",
        "wake",
        "--repeat",
        "3",
        "--measure-only",
        "--list",
    ]);
    assert_eq!(
        options,
        Ok(Options {
            case: Some("wake".into()),
            repeat: 3,
            measure_only: true,
            list: true,
            help: false,
        })
    );
    assert_eq!(parse(&[]).map(|options| options.repeat), Ok(1));
    assert!(parse(&["--repeat", "0"]).is_err());
    assert!(parse(&["--repeat"]).is_err());
    assert!(parse(&["--case"]).is_err());
    assert!(parse(&["--fast"]).is_err());
}

#[test]
fn threshold_file_keys_are_qualified_by_section() {
    let values = thresholds::parse(
        "# comment\n[mpsc_try]\ndeferred_u64_4p_items_s = 200000000\nbad=x\nno_value\n\n\
         [wake]\nmpsc_recv_p50_us=12.5\n",
    );
    assert_eq!(values.len(), 2);
    assert_eq!(values["mpsc_try.deferred_u64_4p_items_s"], 200_000_000.0);
    assert_eq!(values["wake.mpsc_recv_p50_us"], 12.5);
}

#[test]
#[cfg_attr(miri, ignore = "Miri isolation blocks file system access")]
fn missing_threshold_file_selects_smoke_thresholds() {
    let thresholds = Thresholds::read(Path::new("/nonexistent/.perf_hw")).expect("smoke");
    assert_eq!(thresholds.source, Source::Smoke);
    assert_eq!(
        thresholds.get("mpsc_try.deferred_u64_4p_items_s"),
        Some(1_000_000.0)
    );
    assert_eq!(thresholds.get("wake.mpsc_recv_p50_us"), Some(1_000.0));
    assert_eq!(thresholds.get("mpsc_try.deferred_u64_8p_items_s"), None);
}

#[test]
fn hardware_thresholds_report_cells_they_lack() {
    let thresholds = Thresholds::hardware(
        "[mpsc_try]\ndeferred_u64_4p_items_s=1\n[mpsc_async]\ndeferred_u64_2p_items_s=1\n",
    );
    let cells = cells::select(cells::cells(false), Some("mpsc_async.deferred"));
    assert_eq!(
        thresholds.missing(&cells),
        ["mpsc_async.deferred_u64_4p_items_s"]
    );
    assert!(Thresholds::smoke().missing(&cells::cells(true)).is_empty());
}

#[test]
fn throughput_has_a_minimum_and_latency_a_maximum() {
    let throughput = cell("mpsc_try.deferred_u64_4p_items_s");
    let wake = cell("wake.mpsc_recv_p50_us");
    let verdict = thresholds::verdict;
    assert_eq!(verdict(&throughput, 10.0, Some(10.0)), Verdict::Pass(10.0));
    assert_eq!(verdict(&throughput, 9.0, Some(10.0)), Verdict::Fail(10.0));
    assert_eq!(verdict(&wake, 10.0, Some(10.0)), Verdict::Pass(10.0));
    assert_eq!(verdict(&wake, 11.0, Some(10.0)), Verdict::Fail(10.0));
    assert_eq!(verdict(&wake, f64::NAN, Some(10.0)), Verdict::Fail(10.0));
    assert_eq!(verdict(&wake, 11.0, None), Verdict::Unchecked);
    assert_eq!(thresholds::best(&throughput, 9.0, 11.0), 11.0);
    assert_eq!(thresholds::best(&wake, 9.0, 11.0), 9.0);
}

#[test]
fn cargo_messages_yield_bench_executables() {
    let messages = r#"{"reason":"compiler-artifact","target":{"name":"fanring_mpmc"},"executable":"/t/fanring_mpmc-1"}
{"reason":"compiler-artifact","target":{"name":"fanring"},"executable":null}
{"reason":"compiler-artifact","target":{"name":"fanring_batch"},"executable":"/t/fanring_batch-2"}
{"reason":"compiler-artifact","target":{"name":"yring_comparison"},"executable":"/t/yring_comparison-3"}
{"reason":"build-finished","success":true}
not json"#;
    let executables = bench::executables(messages);
    assert_eq!(executables.len(), 2);
    assert_eq!(executables[&Bench::Mpmc], Path::new("/t/fanring_mpmc-1"));
    assert_eq!(
        executables[&Bench::Spsc],
        Path::new("/t/yring_comparison-3")
    );
}

fn environment(request: &Request<'_>) -> HashMap<&'static str, String> {
    bench::environment(request, Path::new("/scratch/1"))
        .into_iter()
        .map(|(key, value)| (key, value.to_string_lossy().into_owned()))
        .collect()
}

#[test]
fn bench_environment_selects_the_run() {
    let request = Request {
        run: cell("mpmc_try.deferred_u64_4p2c_items_s").run,
        implementations: &["fanring-mpmc", "fanring-coordinated-mpmc"],
        sampling: Sampling::FULL,
    };
    let env = environment(&request);
    assert_eq!(env["FANRING_BENCH_CACHE_DIR"], "/scratch/1");
    assert_eq!(
        env["FANRING_BENCH_IMPLS"],
        "fanring-mpmc,fanring-coordinated-mpmc"
    );
    assert_eq!(env["FANRING_BENCH_MODE"], "try");
    assert_eq!(env["FANRING_BENCH_PAYLOADS"], "u64");
    assert_eq!(env["FANRING_BENCH_PRODUCERS"], "4");
    assert_eq!(env["FANRING_BENCH_CONSUMERS"], "2");
    assert_eq!(env["FANRING_BENCH_SAMPLES"], "5");
    assert_eq!(env["FANRING_BENCH_SECS"], "1");
    assert_eq!(env["FANRING_BENCH_WARMUP_SECS"], "0.25");
    assert!(!env.contains_key("FANRING_WAKE_ROUNDS"));
}

#[test]
fn mpsc_and_wake_environments_leave_out_other_settings() {
    let mpsc = Request {
        run: cell("mpsc_blocking.deferred_u64_2p_items_s").run,
        implementations: &["fanring"],
        sampling: Sampling::SMOKE,
    };
    let env = environment(&mpsc);
    assert_eq!(env["FANRING_BENCH_MODE"], "blocking");
    assert!(!env.contains_key("FANRING_BENCH_CONSUMERS"));
    let r#async = Request {
        run: cell("mpsc_async.deferred_u64_4p_items_s").run,
        implementations: &["fanring"],
        sampling: Sampling::SMOKE,
    };
    assert_eq!(environment(&r#async)["FANRING_BENCH_MODE"], "async");
    let wake = Request {
        run: cell("wake.mpsc_recv_p50_us").run,
        implementations: &["fanring", "fanring-mpmc"],
        sampling: Sampling::SMOKE,
    };
    let mut keys: Vec<&str> = environment(&wake).into_keys().collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "FANRING_BENCH_CACHE_DIR",
            "FANRING_BENCH_IMPLS",
            "FANRING_WAKE_ROUNDS"
        ]
    );
}

#[test]
fn cell_values_come_from_matching_rows() {
    let rows = bench::parse_rows(
        r#"{"implementation":"fanring","items_per_sec":3.0,"extra":1}
{"implementation":"fanring","items_per_sec":1.0}

{"implementation":"fanring","items_per_sec":2.0}
{"implementation":"fanring-coordinated","items_per_sec":9.0}"#,
    )
    .expect("rows");
    let deferred = cell("mpsc_try.deferred_u64_4p_items_s");
    assert_eq!(bench::value(&deferred, &rows), Some(2.0));

    let wake = bench::parse_rows(
        r#"{"implementation":"fanring","operation":"recv_wake","p50_ns":8700}
{"implementation":"fanring","operation":"send_wake","p50_ns":9100}
{"implementation":"fanring-mpmc","operation":"recv_wake","p50_ns":1}"#,
    )
    .expect("rows");
    assert_eq!(
        bench::value(&cell("wake.mpsc_recv_p50_us"), &wake),
        Some(8.7)
    );
    assert_eq!(
        bench::value(&cell("wake.mpsc_send_p50_us"), &wake),
        Some(9.1)
    );
    assert_eq!(bench::value(&cell("wake.mpmc_send_p50_us"), &wake), None);
    assert!(bench::parse_rows("{\"items_per_sec\":1}").is_err());
}

#[test]
fn yring_rows_name_the_channel_and_throughput_differently() {
    let rows = bench::parse_rows(
        r#"{"channel":"yring (batch=64)","payload":"[u8; 64]","throughput_items_per_sec":5.0}
{"channel":"yring (batch=1)","payload":"[u8; 64]","throughput_items_per_sec":2.0}"#,
    )
    .expect("rows");
    let batch64 = cell("yring.bytes64_batch64_items_s");
    assert_eq!(bench::value(&batch64, &rows), Some(5.0));
    let batch1 = cell("yring.bytes64_batch1_items_s");
    assert_eq!(bench::value(&batch1, &rows), Some(2.0));
}

#[test]
fn yring_environment_names_its_result_file_and_payload() {
    let request = Request {
        run: cell("yring.bytes32_batch1_items_s").run,
        implementations: &["yring (batch=1)", "yring (batch=64)"],
        sampling: Sampling::SMOKE,
    };
    let env = environment(&request);
    assert_eq!(env.len(), 7);
    // Native separators, so the expected path matches on Windows too.
    let results = Path::new("/scratch/1")
        .join("yring")
        .join("comparison.jsonl");
    assert_eq!(env["YRING_BENCH_RESULTS"], results.to_string_lossy());
    assert_eq!(
        env["YRING_BENCH_CHANNELS"],
        "yring (batch=1),yring (batch=64)"
    );
    assert_eq!(env["YRING_BENCH_PAYLOADS"], "[u8; 32]");
    assert_eq!(env["YRING_BENCH_SAMPLES"], "3");
    assert_eq!(env["YRING_BENCH_SECS"], "0.5");
    assert_eq!(env["YRING_BENCH_WARMUP_SECS"], "0.1");
    assert_eq!(env["YRING_BENCH_SOURCE_REVISION"], "perf-gate");
}

#[test]
fn bench_payload_maps_only_yring_payload_names() {
    assert_eq!(
        cell("yring.bytes128_batch1_items_s").run.bench_payload(),
        "[u8; 128]"
    );
    assert_eq!(cell("yring.u64_batch1_items_s").run.bench_payload(), "u64");
    assert_eq!(
        cell("mpsc_try.deferred_bytes64_4p_items_s")
            .run
            .bench_payload(),
        "bytes64"
    );
}

#[test]
fn median_uses_the_middle_pair_for_even_counts() {
    assert_eq!(bench::median(vec![]), None);
    assert_eq!(bench::median(vec![3.0, 1.0, 2.0]), Some(2.0));
    assert_eq!(bench::median(vec![4.0, 1.0, 3.0, 2.0]), Some(2.5));
}

#[test]
fn build_processes_in_the_repository_block_the_gate() {
    let repo = "/src/fanring";
    let test_binary = "/src/fanring/target/release/deps/mpsc-1a2b";
    assert!(is_build_process(
        "/usr/bin/cargo test",
        repo,
        "/usr/bin/cargo",
        repo
    ));
    assert!(is_build_process(
        "rustc --crate-name fanring /src/fanring/src/lib.rs",
        "/",
        "/usr/bin/rustc",
        repo
    ));
    assert!(is_build_process(test_binary, "/", test_binary, repo));
    assert!(!is_build_process(
        "/usr/bin/cargo build",
        "/src/fanring-old",
        "/usr/bin/cargo",
        repo
    ));
    assert!(!is_build_process(
        "vim src/lib.rs",
        repo,
        "/usr/bin/vim",
        repo
    ));
    assert!(!is_build_process(
        "/bin/bash -c cd /src/fanring && cargo run",
        repo,
        "/usr/bin/bash",
        repo
    ));
    let rebuilt = format!("{test_binary} (deleted)");
    assert!(is_build_process(test_binary, "/", &rebuilt, repo));
}

#[test]
fn parent_pid_skips_command_names_with_spaces_and_parentheses() {
    assert_eq!(parent_pid("4242 (cargo) S 4100 4242 4100 0"), Some(4100));
    assert_eq!(parent_pid("77 (a) b (c)) R 12 77"), Some(12));
    assert_eq!(parent_pid("garbage"), None);
}
