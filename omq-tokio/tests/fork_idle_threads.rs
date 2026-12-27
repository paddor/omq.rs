//! Threads that wait for blocking work are idle in the parent when it forks.
//! The child does not have them, so its locks must not know them either. With
//! Tokio's `parking_lot` feature, a table of the whole process lists the
//! threads that wait, and children hung or crashed on the entries they got.
//!
//! The only test in its binary: no other test may hold a lock at the fork.
#![cfg(unix)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use omq_tokio::{Context, Message, Options, SocketType};

const TIMEOUT: Duration = Duration::from_secs(10);
const HANG_SECONDS: libc::c_uint = 20;

/// What a socket does for logins and large compressed messages, and a message.
fn work(ctx: &Context, rounds: usize) -> Result<(), String> {
    for _ in 0..rounds {
        let finished = Arc::new(AtomicUsize::new(0));
        for _ in 0..24 {
            let finished = finished.clone();
            ctx.handle().spawn_blocking(move || {
                std::thread::sleep(Duration::from_millis(1));
                finished.fetch_add(1, Ordering::Relaxed);
            });
        }

        // Not with a channel of the standard library: on macOS, a thread that
        // waited for one crashes when it does so again in a forked child.
        let end = Instant::now() + TIMEOUT;
        while finished.load(Ordering::Relaxed) < 24 {
            if Instant::now() > end {
                return Err("blocking work did not finish".into());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    let pull = ctx.blocking_socket(SocketType::Pull, Options::default());
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .map_err(|e| format!("bind: {e}"))?;
    let push = ctx.blocking_socket(SocketType::Push, Options::default());
    push.connect(endpoint)
        .map_err(|e| format!("connect: {e}"))?;
    push.send(Message::single("ping"))
        .map_err(|e| format!("send: {e}"))?;
    pull.recv_timeout(TIMEOUT)
        .map_err(|e| format!("recv: {e}"))?;
    Ok(())
}

/// Runs `body` in a forked process and returns its id. The process ends itself
/// after a while, so that none stays behind when it hangs.
fn fork(body: impl FnOnce() -> Result<(), String>) -> libc::pid_t {
    // SAFETY: the child leaves with `_exit`, without running destructors.
    let child = unsafe { libc::fork() };
    assert_ne!(child, -1, "fork failed");
    if child == 0 {
        // SAFETY: only sets a timer for this process.
        unsafe { libc::alarm(HANG_SECONDS) };
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
        let ok = matches!(outcome, Ok(Ok(())));
        if let Ok(Err(error)) = outcome {
            eprintln!("forked process: {error}");
        }

        // SAFETY: ends the child without the parent's atexit handlers.
        unsafe { libc::_exit(i32::from(!ok)) };
    }

    child
}

fn wait(child: libc::pid_t) -> Result<(), String> {
    let mut status = 0;
    // SAFETY: waits for our own child; `status` outlives the call.
    let done = unsafe { libc::waitpid(child, &raw mut status, 0) };
    if done == child && status == 0 {
        Ok(())
    } else if libc::WIFSIGNALED(status) && libc::WTERMSIG(status) == libc::SIGALRM {
        Err("hung".into())
    } else {
        Err(format!("status {status:#x}"))
    }
}

#[test]
fn idle_threads_of_the_parent_do_not_stop_a_forked_child() {
    // Where the threads land in such a table differs for each parent.
    let parents: Vec<_> = (0..8)
        .map(|_| {
            fork(|| {
                let ctx = Context::new();
                work(&ctx, 2)?;
                let children: Vec<_> = (0..4).map(|_| fork(|| work(&Context::new(), 4))).collect();
                let outcomes: Vec<_> = children.into_iter().map(wait).collect();
                outcomes.into_iter().collect()
            })
        })
        .collect();

    let outcomes: Vec<_> = parents.into_iter().map(wait).collect();
    assert!(outcomes.iter().all(Result::is_ok), "{outcomes:?}");
}
