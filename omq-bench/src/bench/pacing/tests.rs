use super::*;

#[test]
fn without_a_cooldown_nothing_is_probed() {
    let pacer = Pacer::new(None);
    let cell = pacer.measure("cell", || 7);

    assert_eq!(cell.result, 7);
    assert_eq!(cell.cpu_speed, None);
    assert_eq!(pacer.summary(), None);
}

#[test]
fn a_cooldown_pauses_and_records_the_speed() {
    let pause = Duration::from_millis(20);
    let pacer = Pacer::new(Some(pause));
    let start = Instant::now();
    let cell = pacer.measure("cell", || start.elapsed());

    assert!(cell.result >= pause);
    assert!(cell.cpu_speed.unwrap() > 0.0);
}

#[test]
fn the_summary_counts_throttled_measurements() {
    let pacer = Pacer::new(None);
    pacer.note_speed("fast", 1.0);
    assert_eq!(pacer.summary(), None);

    pacer.note_speed("slow", 0.8);
    assert!(pacer.summary().unwrap().contains("1 of 2 measurements"));
}

#[test]
fn a_faster_probe_raises_the_reference() {
    let cooldown = Cooldown {
        pause: Duration::ZERO,
        reference: Cell::new(100.0),
    };

    for (rate, expected) in [(90.0, 0.9), (200.0, 1.0), (100.0, 0.5)] {
        assert!((cooldown.relative(rate) - expected).abs() < 1e-9);
    }
}
