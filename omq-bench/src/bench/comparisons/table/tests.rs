use super::*;

#[test]
fn rounds_alternate_between_implementations() {
    let table = Table {
        sizes: &[16, 64],
        impls: &["a", "b", "c"],
        width: 8,
        rounds: 2,
    };
    let mut order = Vec::new();
    let mut finished = Vec::new();

    table.run(
        |name, size| {
            order.push(format!("{name}{size}"));
            order.len()
        },
        |name, size, results| {
            finished.push((format!("{name}{size}"), results));
            String::new()
        },
    );

    assert_eq!(
        order,
        [
            "a16", "b16", "c16", "b16", "c16", "a16", "a64", "b64", "c64", "b64", "c64", "a64"
        ]
    );
    assert_eq!(finished[0], ("a16".to_owned(), vec![1, 6]));
    assert_eq!(finished[5], ("c64".to_owned(), vec![9, 11]));
}

#[test]
fn median_of_an_even_count_is_the_lower_one() {
    assert!((median_by(vec![4.0, 1.0, 3.0, 2.0], |v| *v) - 2.0).abs() < f64::EPSILON);
    assert!((median_by(vec![5.0, 1.0, 3.0], |v| *v) - 3.0).abs() < f64::EPSILON);
}
