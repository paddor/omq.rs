use super::{Cli, Command, RunSub};
use clap::{CommandFactory, Parser};
use std::time::Duration;

fn run(args: &[&str]) -> RunSub {
    let cli = Cli::try_parse_from([&["omq_bench", "run"], args].concat()).unwrap();
    let Command::Run { sub } = cli.command else {
        panic!("not a run command");
    };

    sub
}

#[test]
fn command_definition_is_valid() {
    Cli::command().debug_assert();
}

#[test]
fn compression_commands_keep_their_own_defaults() {
    let RunSub::PushpullLz4(lz4) = run(&["pushpull-lz4"]) else {
        panic!("not pushpull-lz4");
    };

    assert_eq!(lz4.common.transports, "tcp,lz4+tcp");
    assert!((lz4.common.link.warmup_seconds - 0.5).abs() < f64::EPSILON);

    let RunSub::PushpullZstd(zstd) = run(&["pushpull-zstd"]) else {
        panic!("not pushpull-zstd");
    };

    assert_eq!(zstd.common.transports, "zstd+tcp");
    assert!((zstd.common.link.warmup_seconds - 1.0).abs() < f64::EPSILON);
    assert_eq!(zstd.level_range, [-7, 4]);
}

#[test]
fn grouped_comparison_flags_keep_their_names() {
    let RunSub::Comparisons(args) = run(&[
        "comparisons",
        "--curve",
        "--curve-peers=8",
        "--no-pubsub",
        "--pubsub-receiver-workers=2",
        "--latency-iterations=10",
        "--fanin",
        "--fanout-peers=2,3",
    ]) else {
        panic!("not comparisons");
    };

    assert!(args.curve.enabled);
    assert_eq!(args.curve.curve_peers, 8);
    assert!(args.pubsub.no_pubsub);
    assert_eq!(args.pubsub.pubsub_receiver_workers, Some(2));
    assert_eq!(args.latency.latency_iterations, 10);
    assert_eq!(args.latency.latency_warmup, 500);
    assert!(args.fanio.fanin && !args.fanio.fanout);
    assert_eq!(args.fanio.fanout_peers, [2, 3]);
}

#[test]
fn peer_fanout_is_opt_in_with_one_four_and_thirty_two_peers() {
    let RunSub::Comparisons(args) = run(&["comparisons"]) else {
        panic!("not comparisons");
    };

    assert!(!args.fanio.peer_fanout);
    assert_eq!(args.fanio.peer_fanout_peers, [1, 4, 32]);

    let RunSub::Comparisons(args) =
        run(&["comparisons", "--peer-fanout", "--peer-fanout-peers=2,8"])
    else {
        panic!("not comparisons");
    };

    assert!(args.fanio.peer_fanout && !args.fanio.fanout);
    assert_eq!(args.fanio.peer_fanout_peers, [2, 8]);
}

#[test]
fn charts_go_to_doc_charts_unless_told_otherwise() {
    for (args, expected) in [
        (&["omq_bench", "chart"][..], "doc/charts"),
        (
            &["omq_bench", "chart", "main", "--out", "doc/charts/aarch64"],
            "doc/charts/aarch64",
        ),
    ] {
        let Command::Chart { out, .. } = Cli::try_parse_from(args).unwrap().command else {
            panic!("not chart");
        };

        assert_eq!(out.to_str(), Some(expected));
    }
}

#[test]
fn cooldown_is_off_by_default_and_takes_fractional_seconds() {
    for (args, expected) in [
        (&["comparisons"][..], None),
        (
            &["comparisons", "--cooldown", "2.5"],
            Some(Duration::from_millis(2500)),
        ),
    ] {
        let RunSub::Comparisons(args) = run(args) else {
            panic!("not comparisons");
        };

        assert_eq!(args.cooldown, expected);
    }

    for bad in ["-1", "NaN", "soon"] {
        let args = ["omq_bench", "run", "comparisons", "--cooldown", bad];
        assert!(Cli::try_parse_from(args).is_err(), "{bad}");
    }
}
