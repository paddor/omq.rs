//! Context handles and lifecycle.

use crate::error::{CLOSED, CONFIG};
use crate::ffi::OmqGoStatus;
use crate::stats::{CONTEXTS_CREATED, CONTEXTS_FREED, bump};
use omq_tokio::{Context, ContextConfig};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

/// How many open handles each context has, by share key. The last one to close
/// terminates the context. A call on a terminated one would panic.
static OPEN_HANDLES: LazyLock<Mutex<HashMap<u128, usize>>> = LazyLock::new(Mutex::default);

fn open_handles() -> MutexGuard<'static, HashMap<u128, usize>> {
    OPEN_HANDLES.lock().unwrap_or_else(PoisonError::into_inner)
}

pub struct OmqGoContext {
    ctx: Context,
    closed: AtomicBool,
}

impl OmqGoContext {
    fn into_handle(ctx: Context) -> *mut Self {
        bump(&CONTEXTS_CREATED);
        Box::into_raw(Box::new(Self {
            ctx,
            closed: AtomicBool::new(false),
        }))
    }

    pub(crate) const fn context(&self) -> &Context {
        &self.ctx
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn omq_go_context_open(
    io_threads: usize,
    out: *mut *mut OmqGoContext,
) -> OmqGoStatus {
    if out.is_null() {
        return OmqGoStatus::err(CONFIG, "null context output pointer");
    }
    if io_threads == 0 {
        return OmqGoStatus::err(CONFIG, "io_threads must be greater than zero");
    }

    let ctx = Context::with_config(ContextConfig { io_threads });
    open_handles().insert(ctx.share_key(), 1);
    unsafe {
        *out = OmqGoContext::into_handle(ctx);
    }
    OmqGoStatus::ok()
}

#[unsafe(no_mangle)]
pub extern "C" fn omq_go_context_from_share_key(
    high: u64,
    low: u64,
    out: *mut *mut OmqGoContext,
) -> OmqGoStatus {
    if out.is_null() {
        return OmqGoStatus::err(CONFIG, "null context output pointer");
    }
    let key = ((high as u128) << 64) | low as u128;
    let mut handles = open_handles();
    let (Some(count), Some(ctx)) = (handles.get_mut(&key), Context::from_share_key(key)) else {
        return OmqGoStatus::err(CLOSED, "shared context not found");
    };
    *count += 1;
    drop(handles);
    unsafe {
        *out = OmqGoContext::into_handle(ctx);
    }
    OmqGoStatus::ok()
}

#[unsafe(no_mangle)]
pub extern "C" fn omq_go_context_share_key(
    ctx: *mut OmqGoContext,
    high: *mut u64,
    low: *mut u64,
) -> OmqGoStatus {
    if ctx.is_null() || high.is_null() || low.is_null() {
        return OmqGoStatus::err(CONFIG, "null context share key pointer");
    }
    let ctx = unsafe { &*ctx };
    if ctx.closed.load(Ordering::Acquire) {
        return OmqGoStatus::err(CLOSED, "context closed");
    }
    let key = ctx.ctx.share_key();
    unsafe {
        *high = (key >> 64) as u64;
        *low = key as u64;
    }
    OmqGoStatus::ok()
}

#[unsafe(no_mangle)]
pub extern "C" fn omq_go_context_close(ctx: *mut OmqGoContext) {
    if ctx.is_null() {
        return;
    }
    let ctx = unsafe { &*ctx };
    if ctx.closed.swap(true, Ordering::AcqRel) {
        return;
    }

    let key = ctx.ctx.share_key();
    let mut handles = open_handles();
    if let Some(count) = handles.get_mut(&key)
        && *count > 1
    {
        *count -= 1;
        return;
    }
    handles.remove(&key);
    drop(handles);
    ctx.ctx.term();
}

#[unsafe(no_mangle)]
pub extern "C" fn omq_go_context_free(ctx: *mut OmqGoContext) {
    if ctx.is_null() {
        return;
    }
    omq_go_context_close(ctx);
    bump(&CONTEXTS_FREED);
    unsafe {
        drop(Box::from_raw(ctx));
    }
}
