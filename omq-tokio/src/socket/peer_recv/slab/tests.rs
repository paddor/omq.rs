use super::*;

fn start(payload: &Payload) -> usize {
    payload.as_slice().as_ptr() as usize
}

#[test]
fn small_copies_share_a_slab_until_it_is_full() {
    let mut slab = CopySlab::default();
    let first = slab.copy(&[1; 512]);
    let second = slab.copy(&[2; 512]);
    assert_eq!(first.as_slice(), [1; 512]);
    assert_eq!(second.as_slice(), [2; 512]);
    assert_eq!(start(&first) + 512, start(&second));
    assert_eq!(first.retained_size(), second.retained_size());

    let third = slab.copy(&[3; 512]);
    let range = start(&first)..start(&first) + FIRST_SLAB_BYTES;
    assert!(!range.contains(&start(&third)), "a full slab is replaced");
}

#[test]
fn slabs_grow_while_they_fill_up_to_the_largest_size() {
    let mut slab = CopySlab::default();
    let mut sizes = Vec::new();
    let mut slab_start = None;
    let mut used = 0;

    for _ in 0..64 {
        let copy = slab.copy(&[7; 1024]);
        if slab_start.is_some_and(|slab_start| start(&copy) == slab_start + used) {
            used += 1024;
        } else {
            if slab_start.is_some() {
                sizes.push(used);
            }
            slab_start = Some(start(&copy));
            used = 1024;
        }
    }

    assert_eq!(&sizes[..5], [1024, 2048, 4096, 8192, SLAB_BYTES]);
    assert!(sizes[5..].iter().all(|size| *size == SLAB_BYTES));
}

#[test]
fn large_copies_are_exactly_sized_and_leave_the_slab_alone() {
    let mut slab = CopySlab::default();
    let small = slab.copy(&[1; 100]);
    let large = slab.copy(&[2; SLAB_MAX_COPY + 1]);
    let after = slab.copy(&[3; 100]);
    assert_eq!(large.as_slice(), [2; SLAB_MAX_COPY + 1]);
    assert_eq!(start(&small) + 100, start(&after));
}

#[test]
fn a_copy_outlives_the_slab_owner() {
    let mut slab = CopySlab::default();
    let copy = slab.copy(b"payload kept after the sink is gone");
    drop(slab);
    assert_eq!(copy.as_slice(), b"payload kept after the sink is gone");
}
