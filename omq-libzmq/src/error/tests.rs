use super::*;

/// Programs set `errno` to zero, call something, and look at `zmq_errno`
/// without a failure to go by.
#[test]
fn a_reset_errno_hides_the_error_of_an_earlier_call() {
    assert_eq!(crate::zmq_close(std::ptr::null_mut()), -1);
    assert_eq!(zmq_errno(), ENOTSOCK);
    // SAFETY: this thread's errno slot.
    unsafe { *c_errno().unwrap() = 0 };
    assert_eq!(zmq_errno(), 0);

    assert_eq!(crate::zmq_close(std::ptr::null_mut()), -1);
    assert_eq!(zmq_errno(), ENOTSOCK);
    // Another library call does not count as a reset.
    // SAFETY: this thread's errno slot.
    unsafe { *c_errno().unwrap() = libc::ENOENT };
    assert_eq!(zmq_errno(), ENOTSOCK);
}
