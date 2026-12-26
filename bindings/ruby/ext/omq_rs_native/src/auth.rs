use std::ffi::{CStr, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use bytes::Bytes;
use rb_sys::VALUE;

use crate::notify::PipeNotify;
#[cfg(feature = "curve")]
use crate::options::parse_curve_public_key;
use crate::rb::{self, RbResult, RubyErr};

/// Where the thread of an authenticator finds its callback.
const CALLBACK: &CStr = c"callback";

/// Handshake facts handed to the Ruby auth callback as a hash.
struct AuthPeer {
    public_key: [u8; 32],
    identity: Option<Bytes>,
    peer_address: Option<String>,
    username: Option<String>,
    password: Option<String>,
}

struct AuthRequest {
    peer: AuthPeer,
    reply: flume::Sender<bool>,
}

/// What wakes the worker and whether it has to end.
struct AuthSignal {
    notify: PipeNotify,
    stopping: AtomicBool,
}

/// The Ruby thread that calls an authenticator.
pub struct AuthWorker {
    generation: u32,
    signal: Arc<AuthSignal>,
    callback: VALUE,
    thread: VALUE,
}

impl AuthWorker {
    /// Whether the thread belongs to a parent process.
    pub fn is_foreign(&self) -> bool {
        self.generation != crate::runtime::generation()
    }

    /// Stop the thread and wait for a callback that runs. An exception for the
    /// caller, such as a timeout, ends the wait.
    pub fn stop(self) -> RbResult<()> {
        let thread = self.thread;
        // The callback may close the socket itself.
        let waits = !self.is_foreign() && unsafe { rb_sys::rb_thread_current() } != thread;
        self.request_stop();
        if waits {
            rb::call_method_0(thread, c"join")?;
        }
        Ok(())
    }

    /// Stop the thread. It rejects the peers that still wait for an answer.
    pub fn request_stop(self) {
        if self.is_foreign() {
            std::mem::forget(self);
            return;
        }

        self.signal.stopping.store(true, Ordering::Release);
        self.signal.notify.notify();
    }

    pub fn callback(&self) -> VALUE {
        self.callback
    }

    pub fn thread(&self) -> VALUE {
        self.thread
    }
}

struct WorkerData {
    // This drops what is left in the queue when the worker ends, unlike flume.
    requests: mpsc::Receiver<AuthRequest>,
    signal: Arc<AuthSignal>,
}

impl WorkerData {
    fn serve(&self) -> RbResult<()> {
        while let Some(AuthRequest { peer, reply }) = self.next_request()? {
            let _ = reply.send(invoke_callback(&peer)?);
        }
        Ok(())
    }

    /// The next request, or `None` once the worker has to end.
    fn next_request(&self) -> RbResult<Option<AuthRequest>> {
        let AuthSignal { notify, stopping } = &*self.signal;
        loop {
            notify.park_begin();
            let request = self.requests.try_recv();
            if stopping.load(Ordering::Acquire) {
                return Ok(None);
            }
            match request {
                Ok(request) => {
                    notify.cancel_park();
                    return Ok(Some(request));
                }
                Err(mpsc::TryRecvError::Disconnected) => return Ok(None),
                Err(mpsc::TryRecvError::Empty) => {}
            }

            rb::protect_unit(|| unsafe {
                rb_sys::rb_thread_wait_fd(notify.read_fd());
            })?;
            notify.clear();
        }
    }
}

unsafe extern "C" fn auth_worker_main(data: *mut c_void) -> VALUE {
    let served = {
        let data = unsafe { Box::from_raw(data.cast::<WorkerData>()) };
        catch_unwind(AssertUnwindSafe(|| data.serve())).unwrap_or(Ok(()))
    };
    match served {
        Ok(()) => rb::qnil(),
        // The thread was killed. Nothing in this frame is left to drop.
        Err(killed) => rb::raise(killed),
    }
}

/// Call the Ruby callback with the peer hash; any truthy result accepts.
/// A raised exception rejects the peer. Fails only if the thread was killed.
fn invoke_callback(peer: &AuthPeer) -> RbResult<bool> {
    let accepts = || {
        let hash = peer_hash(peer)?;
        let callback = rb::attached(unsafe { rb_sys::rb_thread_current() }, CALLBACK)?;
        if callback == rb::qnil() {
            return Ok(false);
        }
        let value = rb::call_method_1(callback, c"call", hash)?;
        Ok(value != rb::qfalse() && value != rb::qnil())
    };
    accepts().or_else(|error: RubyErr| error.rescue().map(|()| false))
}

fn peer_hash(peer: &AuthPeer) -> RbResult<VALUE> {
    let hash = rb::hash_new()?;

    // PLAIN peers carry a username; only CURVE peers expose a public key.
    let key = if peer.username.is_some() {
        rb::qnil()
    } else {
        #[cfg(feature = "curve")]
        {
            let key = omq_proto::CurvePublicKey::from_bytes(peer.public_key)
                .to_z85()
                .into_bytes();
            rb::new_binary_string(&key)?
        }
        #[cfg(not(feature = "curve"))]
        {
            let _ = peer.public_key;
            rb::qnil()
        }
    };
    rb::hash_aset(hash, rb::symbol("public_key")?, key)?;

    let identity = match &peer.identity {
        Some(value) => rb::new_binary_string(value)?,
        None => rb::qnil(),
    };
    rb::hash_aset(hash, rb::symbol("identity")?, identity)?;

    let peer_address = match &peer.peer_address {
        Some(value) => rb::new_utf8_string(value)?,
        None => rb::qnil(),
    };
    rb::hash_aset(hash, rb::symbol("peer_address")?, peer_address)?;

    let username = match &peer.username {
        Some(value) => rb::new_utf8_string(value)?,
        None => rb::qnil(),
    };
    rb::hash_aset(hash, rb::symbol("username")?, username)?;

    let password = match &peer.password {
        Some(value) => rb::new_utf8_string(value)?,
        None => rb::qnil(),
    };
    rb::hash_aset(hash, rb::symbol("password")?, password)?;
    Ok(hash)
}

#[cfg(feature = "curve")]
pub fn allowed_keys(value: VALUE) -> RbResult<omq_proto::Authenticator> {
    let count = rb::array_len(value)?;
    let mut keys = std::collections::HashSet::with_capacity(count);
    for index in 0..count {
        let value = rb::array_entry(value, index)?;
        let bytes = rb::value_to_bytes(value)?;
        let key = parse_curve_public_key(&bytes, "CURVE allowlist key")?;
        keys.insert(*key.as_bytes());
    }
    Ok(omq_proto::Authenticator::new(move |peer| {
        keys.contains(&peer.public_key)
    }))
}

pub fn callback(callback: VALUE) -> RbResult<(omq_proto::Authenticator, AuthWorker)> {
    let thread_name = rb::new_utf8_string("omq-auth")?;
    let (requests, receiver) = mpsc::channel();
    let signal = Arc::new(AuthSignal {
        notify: PipeNotify::new()?,
        stopping: AtomicBool::new(false),
    });
    let data = Box::new(WorkerData {
        requests: receiver,
        signal: Arc::clone(&signal),
    });
    let raw = Box::into_raw(data);
    let thread = rb::protect_value(|| unsafe {
        rb_sys::rb_thread_create(Some(auth_worker_main), raw.cast::<c_void>())
    });
    let thread = match thread {
        Ok(thread) => thread,
        Err(error) => {
            unsafe { drop(Box::from_raw(raw)) };
            return Err(error);
        }
    };

    let auth_signal = Arc::clone(&signal);
    let authenticator = omq_proto::Authenticator::new(move |peer| {
        let (reply, result) = flume::bounded(1);
        let request = AuthRequest {
            peer: AuthPeer {
                public_key: peer.public_key,
                identity: peer.identity.clone(),
                peer_address: peer.peer_address.clone(),
                username: peer.username.clone(),
                password: peer.password.clone(),
            },
            reply,
        };
        if requests.send(request).is_err() {
            return false;
        }
        auth_signal.notify.notify();
        result.recv().unwrap_or(false)
    });
    let worker = AuthWorker {
        generation: crate::runtime::generation(),
        signal,
        callback,
        thread,
    };
    // The callback goes with the socket, which can be collected before the
    // thread has ended. It often refers to the socket, so the thread must not
    // keep it alive.
    let named = rb::attach_weak(thread, CALLBACK, callback)
        .and_then(|()| rb::call_method_1(thread, c"name=", thread_name));
    if let Err(error) = named {
        worker.request_stop();
        return Err(error);
    }
    Ok((authenticator, worker))
}
