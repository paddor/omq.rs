use std::collections::HashMap;
use std::ffi::c_void;
use std::mem;
use std::ptr;
use std::slice;
use std::str::FromStr;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use bytes::Bytes;
use napi::bindgen_prelude::{
    AsyncBlock, AsyncBlockBuilder, BufferSlice, Env, FromNapiValue, TypedArrayType, Uint8Array,
    Uint32Array,
};
use napi::{Either, Error as NapiError, Result, Status, sys};
use napi_derive::napi;
use omq_tokio::options::WorkloadProfile;
use omq_tokio::{
    Context as OmqContext, ContextConfig, CurveKeypair, CurvePublicKey, CurveSecretKey, Endpoint,
    Message, OnMute, Options, ReconnectPolicy, SocketType, TrySendError,
};
use tokio_util::sync::CancellationToken;

mod closes;
mod send_order;

use closes::Closes;
use send_order::WaitingSends;

#[napi_derive::module_init]
fn init_async_runtime() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("omq-node-async")
        .enable_all()
        .build()
        .expect("create omq-node async runtime");
    napi::bindgen_prelude::create_custom_tokio_runtime(runtime);
}

#[derive(Debug)]
struct ContextState {
    ctx: RwLock<Option<OmqContext>>,
    sockets: Mutex<Vec<Weak<SocketState>>>,
    /// Closes of collected sockets.
    closes: Arc<Closes>,
    closed: AtomicBool,
    owns_runtime: bool,
    share_key: u128,
}

impl ContextState {
    fn register_socket(&self, socket: &Arc<SocketState>) -> Result<()> {
        let mut sockets = self
            .sockets
            .lock()
            .map_err(|_| napi_error("context socket list poisoned"))?;
        if sockets.len() == sockets.capacity() {
            // Room for as many again keeps this rare.
            sockets.retain(|socket| socket.strong_count() > 0);
            let live = sockets.len();
            sockets.reserve(live.max(16));
        }
        sockets.push(Arc::downgrade(socket));
        Ok(())
    }

    fn close_live_sockets(&self) {
        let sockets = match self.sockets.lock() {
            Ok(mut guard) => mem::take(&mut *guard),
            Err(_) => return,
        };
        for socket in sockets.into_iter().filter_map(|socket| socket.upgrade()) {
            let _ = socket.close_socket();
        }
        self.closes.wait();
    }
}

impl SocketState {
    fn socket_clone(&self) -> Result<omq_tokio::blocking::Socket> {
        self.check_open()?;
        let guard = self
            .socket
            .read()
            .map_err(|_| napi_error("socket lock poisoned"))?;
        guard
            .as_ref()
            .map(omq_tokio::blocking::Socket::clone_shared)
            .ok_or_else(|| napi_error("socket closed"))
    }

    fn take_socket(&self) -> Result<Option<omq_tokio::blocking::Socket>> {
        self.socket
            .write()
            .map_err(|_| napi_error("socket lock poisoned"))
            .map(|mut guard| guard.take())
    }

    fn close_socket(&self) -> Result<()> {
        self.cancel_all_recvs()?;
        if !self.closed.swap(true, Ordering::AcqRel)
            && let Some(socket) = self.take_socket()?
        {
            socket.close().map_err(map_omq_error)?;
        }
        Ok(())
    }

    /// Close without waiting. The socket still sends what is left, for as
    /// long as it lingers.
    fn close_in_background(&self) -> Result<()> {
        let Some(in_environment) = closes::begin_in_environment() else {
            return self.close_socket();
        };
        self.cancel_all_recvs()?;
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let Some(socket) = self.take_socket()? else {
            return Ok(());
        };

        let in_context = self.context_closes.begin();
        let context = self.context.clone();
        let runtime = context.handle().clone();
        runtime.spawn(async move {
            let _ = socket.into_async().close().await;
            drop((in_context, in_environment));
            // Its runtime runs this task, so it has to stay until here.
            drop(context);
        });
        Ok(())
    }

    fn register_recv(&self, id: u32, cancel: CancellationToken) -> Result<()> {
        let mut recvs = self
            .recv_cancels
            .lock()
            .map_err(|_| napi_error("receive cancellation map poisoned"))?;
        if recvs.contains_key(&id) {
            return Err(napi_error("duplicate receive cancellation id"));
        }
        recvs.insert(id, cancel);
        Ok(())
    }

    fn finish_recv(&self, id: u32) {
        if let Ok(mut recvs) = self.recv_cancels.lock() {
            recvs.remove(&id);
        }
    }

    fn cancel_recv(&self, id: u32) -> Result<()> {
        let cancel = self
            .recv_cancels
            .lock()
            .map_err(|_| napi_error("receive cancellation map poisoned"))?
            .get(&id)
            .cloned();
        if let Some(cancel) = cancel {
            cancel.cancel();
        }
        Ok(())
    }

    fn cancel_all_recvs(&self) -> Result<()> {
        let recvs = mem::take(
            &mut *self
                .recv_cancels
                .lock()
                .map_err(|_| napi_error("receive cancellation map poisoned"))?,
        );
        for cancel in recvs.into_values() {
            cancel.cancel();
        }
        Ok(())
    }

    fn check_open(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(napi_error("socket closed"));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct SocketState {
    socket_type: SocketType,
    socket: RwLock<Option<omq_tokio::blocking::Socket>>,
    waiting_sends: Arc<WaitingSends>,
    recv_cancels: Mutex<HashMap<u32, CancellationToken>>,
    closed: AtomicBool,
    context: OmqContext,
    context_closes: Arc<Closes>,
}

#[derive(Debug)]
#[napi]
pub struct NativeContext {
    inner: Arc<ContextState>,
}

#[derive(Debug)]
#[napi]
pub struct NativeSocket {
    inner: Arc<SocketState>,
}

#[expect(
    missing_debug_implementations,
    reason = "napi typed arrays do not implement Debug"
)]
#[napi(object)]
pub struct NativeContextOptions {
    pub io_threads: Option<u32>,
}

#[expect(
    missing_debug_implementations,
    reason = "napi typed arrays do not implement Debug"
)]
#[napi(object)]
pub struct NativeSocketOptions {
    pub identity: Option<Uint8Array>,
    pub send_high_water_mark: Option<u32>,
    pub receive_high_water_mark: Option<u32>,
    pub reconnect_initial_delay_ms: Option<u32>,
    pub reconnect_max_delay_ms: Option<u32>,
    pub linger_ms: Option<i64>,
    pub router_mandatory: Option<bool>,
    pub conflate: Option<bool>,
    pub xpub_nodrop: Option<bool>,
    pub xpub_verbose: Option<bool>,
    pub xpub_verboser: Option<bool>,
    pub max_message_parts: Option<i64>,
    pub max_peer_subscriptions: Option<i64>,
    pub on_mute: Option<String>,
    pub workload_profile: Option<String>,
    pub compression_dictionary: Option<Uint8Array>,
    pub plain: Option<NativePlainOptions>,
    pub curve: Option<NativeCurveOptions>,
}

#[expect(missing_debug_implementations, reason = "napi object")]
#[napi(object)]
pub struct NativePlainOptions {
    pub username: Option<String>,
    pub password: Option<String>,
    pub usernames: Option<Vec<String>>,
    pub passwords: Option<Vec<String>>,
    pub server: Option<bool>,
}

#[expect(missing_debug_implementations, reason = "napi object")]
#[napi(object)]
pub struct NativeCurveOptions {
    pub server_key: Option<String>,
    pub public_key: String,
    pub secret_key: String,
    pub server: Option<bool>,
}

#[derive(Debug)]
#[napi(object)]
pub struct NativeCurveKeypair {
    pub public_key: String,
    pub secret_key: String,
}

#[expect(
    missing_debug_implementations,
    reason = "napi typed arrays do not implement Debug"
)]
#[napi(object)]
pub struct NativePackedMessages {
    pub data: Uint8Array,
    pub part_offsets: Uint32Array,
    pub part_lengths: Uint32Array,
    pub message_parts: Uint32Array,
}

#[expect(
    missing_debug_implementations,
    reason = "napi typed arrays do not implement Debug"
)]
#[napi(object)]
pub struct NativeRoutedMessage {
    pub parts: Vec<Uint8Array>,
    pub routing_id: u32,
}

#[napi]
impl NativeContext {
    #[napi(constructor)]
    pub fn new(env: Env, options: Option<NativeContextOptions>) -> Result<Self> {
        closes::watch_environment(&env)?;
        let io_threads = options
            .and_then(|options| options.io_threads)
            .unwrap_or(1)
            .max(1) as usize;
        let ctx = OmqContext::with_config(ContextConfig { io_threads });
        let share_key = ctx.share_key();
        Ok(Self {
            inner: Arc::new(ContextState {
                ctx: RwLock::new(Some(ctx)),
                sockets: Mutex::new(Vec::new()),
                closes: Arc::default(),
                closed: AtomicBool::new(false),
                owns_runtime: true,
                share_key,
            }),
        })
    }

    #[napi]
    pub fn socket(
        &self,
        socket_type: String,
        options: Option<NativeSocketOptions>,
    ) -> Result<NativeSocket> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(napi_error("context closed"));
        }
        let ctx_guard = self
            .inner
            .ctx
            .read()
            .map_err(|_| napi_error("context lock poisoned"))?;
        let ctx = ctx_guard
            .as_ref()
            .ok_or_else(|| napi_error("context closed"))?;
        if ctx.is_terminated() {
            return Err(napi_error("context closed"));
        }
        let socket_type = parse_socket_type(&socket_type)?;
        let options = build_options(options)?;
        let socket = ctx.blocking_socket(socket_type, options);
        let inner = Arc::new(SocketState {
            socket_type,
            socket: RwLock::new(Some(socket)),
            waiting_sends: Arc::default(),
            recv_cancels: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
            context: ctx.clone(),
            context_closes: Arc::clone(&self.inner.closes),
        });
        self.inner.register_socket(&inner)?;
        Ok(NativeSocket { inner })
    }

    #[napi]
    pub fn close(&self) {
        if !self.inner.closed.swap(true, Ordering::AcqRel) {
            let ctx = self.inner.ctx.write().ok().and_then(|mut guard| {
                self.inner.close_live_sockets();
                guard.take()
            });
            if let Some(ctx) = ctx
                && self.inner.owns_runtime
            {
                ctx.term();
            }
        }
    }

    #[napi]
    pub fn share_key(&self) -> String {
        format!("{:032x}", self.inner.share_key)
    }
}

#[napi]
impl NativeSocket {
    #[napi]
    pub fn bind(&self, endpoint: String) -> Result<String> {
        let endpoint = parse_endpoint(&endpoint)?;
        self.with_socket_ref(|socket| {
            socket
                .bind(endpoint)
                .map(|bound| bound.to_string())
                .map_err(map_omq_error)
        })
    }

    #[napi]
    pub fn connect(&self, endpoint: String) -> Result<()> {
        let endpoint = parse_endpoint(&endpoint)?;
        self.with_socket_ref(|socket| socket.connect(endpoint).map_err(map_omq_error))
    }

    #[napi]
    pub fn unbind(&self, endpoint: String) -> Result<()> {
        let endpoint = parse_endpoint(&endpoint)?;
        self.with_socket_ref(|socket| socket.unbind(endpoint).map_err(map_omq_error))
    }

    #[napi]
    pub fn disconnect(&self, endpoint: String) -> Result<()> {
        let endpoint = parse_endpoint(&endpoint)?;
        self.with_socket_ref(|socket| socket.disconnect(endpoint).map_err(map_omq_error))
    }

    #[napi]
    pub fn send(&self, parts: Vec<Uint8Array>) -> Result<()> {
        self.send_message_sync(message_from_parts(parts))
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn send_async(&self, env: Env, parts: Vec<Uint8Array>) -> Result<AsyncBlock<()>> {
        self.send_in_turn(&env, message_from_parts(parts))
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn send_routed_async(
        &self,
        env: Env,
        parts: Vec<Uint8Array>,
        routing_id: u32,
    ) -> Result<AsyncBlock<()>> {
        self.send_in_turn(&env, message_from_parts(parts).with_routing_id(routing_id))
    }

    fn send_in_turn(&self, env: &Env, message: Message) -> Result<AsyncBlock<()>> {
        let socket = self.socket_clone()?.into_async();
        let mut turn = self
            .inner
            .waiting_sends
            .turn(self.inner.socket_type, &message);
        AsyncBlockBuilder::new(async move {
            turn.wait().await;
            socket.send(message).await.map_err(map_omq_error)
        })
        .build(env)
    }

    #[napi]
    pub fn try_send(&self, parts: Vec<Uint8Array>) -> Result<bool> {
        self.try_send_message(message_from_parts(parts))
    }

    #[napi]
    pub fn try_send_routed(&self, parts: Vec<Uint8Array>, routing_id: u32) -> Result<bool> {
        self.try_send_message(message_from_parts(parts).with_routing_id(routing_id))
    }

    #[napi]
    pub fn try_send_one(&self, payload: Uint8Array) -> Result<bool> {
        self.try_send_message(Message::from_slice(payload.as_ref()))
    }

    #[napi]
    pub fn try_send_buffer(&self, payload: BufferSlice) -> Result<bool> {
        self.try_send_message(Message::from_slice(payload.as_ref()))
    }

    fn try_send_message(&self, message: Message) -> Result<bool> {
        let inner = &self.inner;
        if inner.waiting_sends.precede(inner.socket_type, &message) {
            return Ok(false);
        }

        self.with_socket_ref(|socket| match socket.try_send(message) {
            Ok(()) => Ok(true),
            Err(TrySendError::Full(_)) => Ok(false),
            Err(TrySendError::Closed) => Err(napi_error("socket closed")),
            Err(TrySendError::Error(error)) => Err(map_omq_error(error)),
        })
    }

    #[napi]
    pub fn send_sync(&self, parts: Vec<Uint8Array>) -> Result<()> {
        self.send_message_sync(message_from_parts(parts))
    }

    #[napi]
    pub fn send_routed_sync(&self, parts: Vec<Uint8Array>, routing_id: u32) -> Result<()> {
        self.send_message_sync(message_from_parts(parts).with_routing_id(routing_id))
    }

    #[napi]
    pub fn send_one_sync(&self, payload: Uint8Array) -> Result<()> {
        self.send_message_sync(Message::from_slice(payload.as_ref()))
    }

    #[napi]
    pub fn send_buffer_sync(&self, payload: BufferSlice) -> Result<()> {
        self.send_message_sync(Message::from_slice(payload.as_ref()))
    }

    fn send_message_sync(&self, message: Message) -> Result<()> {
        let inner = &self.inner;
        if inner.waiting_sends.precede(inner.socket_type, &message) {
            inner
                .waiting_sends
                .turn(inner.socket_type, &message)
                .wait_blocking();
        }

        self.with_socket_ref(|socket| socket.send(message).map_err(map_omq_error))
    }

    #[napi]
    pub fn send_group_sync(&self, group: Uint8Array, payload: Uint8Array) -> Result<()> {
        self.with_socket_ref(|socket| {
            socket
                .send_group(
                    Bytes::copy_from_slice(group.as_ref()),
                    Bytes::copy_from_slice(payload.as_ref()),
                )
                .map_err(map_omq_error)
        })
    }

    #[napi]
    pub fn recv(&self, env: Env) -> Result<Vec<Uint8Array>> {
        self.with_socket_ref(|socket| {
            socket
                .recv()
                .map_err(map_omq_error)
                .and_then(|message| message_to_arrays(&env, message))
        })
    }

    #[napi]
    pub fn recv_sync(&self, env: Env) -> Result<Vec<Uint8Array>> {
        self.with_socket_ref(|socket| {
            socket
                .recv()
                .map_err(map_omq_error)
                .and_then(|message| message_to_arrays(&env, message))
        })
    }

    #[napi]
    pub fn recv_raw_sync(&self, env: Env) -> Result<Either<Uint8Array, Vec<Uint8Array>>> {
        self.with_socket_ref(|socket| {
            socket
                .recv()
                .map_err(map_omq_error)
                .and_then(|message| message_to_raw(&env, message))
        })
    }

    #[napi(ts_return_type = "Promise<Uint8Array | Array<Uint8Array>>")]
    pub fn recv_raw(
        &self,
        env: Env,
        cancel_id: Option<u32>,
    ) -> Result<AsyncBlock<Either<Uint8Array, Vec<Uint8Array>>>> {
        let socket = self.socket_clone()?.into_async();
        let cancel = CancellationToken::new();
        if let Some(id) = cancel_id {
            self.inner.register_recv(id, cancel.clone())?;
        }
        let state = self.inner.clone();
        let block = AsyncBlockBuilder::build_with_map(
            &env,
            async move {
                let result = match cancel.run_until_cancelled_owned(socket.recv()).await {
                    Some(result) => result.map_err(map_omq_error),
                    None => Err(NapiError::new(Status::Cancelled, "recv aborted")),
                };
                if let Some(id) = cancel_id {
                    state.finish_recv(id);
                }
                result
            },
            |env, message| message_to_raw(&env, message),
        );
        if block.is_err()
            && let Some(id) = cancel_id
        {
            self.inner.finish_recv(id);
        }
        block
    }

    #[napi(ts_return_type = "Promise<NativeRoutedMessage>")]
    pub fn recv_routed(
        &self,
        env: Env,
        cancel_id: Option<u32>,
    ) -> Result<AsyncBlock<NativeRoutedMessage>> {
        let socket = self.socket_clone()?.into_async();
        let cancel = CancellationToken::new();
        if let Some(id) = cancel_id {
            self.inner.register_recv(id, cancel.clone())?;
        }
        let state = self.inner.clone();
        let block = AsyncBlockBuilder::build_with_map(
            &env,
            async move {
                let result = match cancel.run_until_cancelled_owned(socket.recv()).await {
                    Some(result) => result.map_err(map_omq_error),
                    None => Err(NapiError::new(Status::Cancelled, "recv aborted")),
                };
                if let Some(id) = cancel_id {
                    state.finish_recv(id);
                }
                result
            },
            |env, message| message_to_routed(&env, message),
        );
        if block.is_err()
            && let Some(id) = cancel_id
        {
            self.inner.finish_recv(id);
        }
        block
    }

    #[napi]
    pub fn cancel_recv(&self, cancel_id: u32) -> Result<()> {
        self.inner.cancel_recv(cancel_id)
    }

    #[napi]
    pub fn recv_timeout(&self, env: Env, timeout_ms: u32) -> Result<Option<Vec<Uint8Array>>> {
        self.with_socket_ref(|socket| {
            match socket.recv_timeout(Duration::from_millis(timeout_ms.into())) {
                Ok(message) => Ok(Some(message_to_arrays(&env, message)?)),
                Err(omq_tokio::Error::Timeout | omq_tokio::Error::WouldBlock) => Ok(None),
                Err(error) => Err(map_omq_error(error)),
            }
        })
    }

    #[napi]
    pub fn try_recv(&self, env: Env) -> Result<Option<Vec<Uint8Array>>> {
        self.with_socket_ref(|socket| match socket.try_recv() {
            Ok(message) => Ok(Some(message_to_arrays(&env, message)?)),
            Err(omq_tokio::Error::Timeout | omq_tokio::Error::WouldBlock) => Ok(None),
            Err(error) => Err(map_omq_error(error)),
        })
    }

    #[napi]
    pub fn try_recv_raw(&self, env: Env) -> Result<Option<Either<Uint8Array, Vec<Uint8Array>>>> {
        self.with_socket_ref(|socket| match socket.try_recv() {
            Ok(message) => Ok(Some(message_to_raw(&env, message)?)),
            Err(omq_tokio::Error::Timeout | omq_tokio::Error::WouldBlock) => Ok(None),
            Err(error) => Err(map_omq_error(error)),
        })
    }

    #[napi]
    pub fn recv_routed_sync(&self, env: Env) -> Result<NativeRoutedMessage> {
        self.with_socket_ref(|socket| {
            socket
                .recv()
                .map_err(map_omq_error)
                .and_then(|message| message_to_routed(&env, message))
        })
    }

    #[napi]
    pub fn try_recv_routed(&self, env: Env) -> Result<Option<NativeRoutedMessage>> {
        self.with_socket_ref(|socket| match socket.try_recv() {
            Ok(message) => Ok(Some(message_to_routed(&env, message)?)),
            Err(omq_tokio::Error::Timeout | omq_tokio::Error::WouldBlock) => Ok(None),
            Err(error) => Err(map_omq_error(error)),
        })
    }

    #[napi]
    pub fn recv_raw_many_sync(
        &self,
        env: Env,
        max: u32,
    ) -> Result<Vec<Either<Uint8Array, Vec<Uint8Array>>>> {
        let max = max as usize;
        let mut out = Vec::with_capacity(max.min(512));
        self.with_socket_ref(|socket| match socket.recv_many_into(max, &mut out) {
            Ok(_) => out
                .into_iter()
                .map(|message| message_to_raw(&env, message))
                .collect(),
            Err(error) => Err(map_omq_error(error)),
        })
    }

    #[napi]
    pub fn recv_packed_many_sync(&self, env: Env, max: u32) -> Result<NativePackedMessages> {
        let max = max as usize;
        let mut out = Vec::with_capacity(max.min(512));
        self.with_socket_ref(|socket| match socket.recv_many_into(max, &mut out) {
            Ok(_) => messages_to_packed(&env, out),
            Err(error) => Err(map_omq_error(error)),
        })
    }

    #[napi]
    pub fn try_recv_raw_many_sync(
        &self,
        env: Env,
        max: u32,
    ) -> Result<Vec<Either<Uint8Array, Vec<Uint8Array>>>> {
        let max = max as usize;
        let mut out = Vec::with_capacity(max.min(512));
        self.with_socket_ref(|socket| match socket.try_recv_many_into(max, &mut out) {
            Ok(_) => out
                .into_iter()
                .map(|message| message_to_raw(&env, message))
                .collect(),
            Err(omq_tokio::Error::Timeout | omq_tokio::Error::WouldBlock) => Ok(Vec::new()),
            Err(error) => Err(map_omq_error(error)),
        })
    }

    #[napi]
    pub fn try_recv_packed_many_sync(&self, env: Env, max: u32) -> Result<NativePackedMessages> {
        let max = max as usize;
        let mut out = Vec::with_capacity(max.min(512));
        self.with_socket_ref(|socket| match socket.try_recv_many_into(max, &mut out) {
            Ok(_) => messages_to_packed(&env, out),
            Err(omq_tokio::Error::Timeout | omq_tokio::Error::WouldBlock) => {
                messages_to_packed(&env, Vec::new())
            }
            Err(error) => Err(map_omq_error(error)),
        })
    }

    #[napi]
    pub fn wait_connected_sync(&self, min_peers: u32, timeout_ms: u32) -> Result<u32> {
        self.with_socket_ref(|socket| {
            socket
                .wait_connected(min_peers as usize, Duration::from_millis(timeout_ms.into()))
                .map(|count| count as u32)
                .map_err(map_omq_error)
        })
    }

    #[napi]
    pub fn recv_many_sync(
        &self,
        env: Env,
        max: u32,
        timeout_ms: Option<u32>,
    ) -> Result<Vec<Vec<Uint8Array>>> {
        let max = max as usize;
        let mut out = Vec::with_capacity(max.min(512));
        self.with_socket_ref(|socket| {
            let received = match timeout_ms {
                Some(timeout_ms) => socket.recv_many_timeout_into(
                    max,
                    Duration::from_millis(timeout_ms.into()),
                    &mut out,
                ),
                None => socket.recv_many_into(max, &mut out),
            };
            match received {
                Ok(_) => out
                    .into_iter()
                    .map(|message| message_to_arrays(&env, message))
                    .collect(),
                Err(omq_tokio::Error::Timeout | omq_tokio::Error::WouldBlock) => Ok(Vec::new()),
                Err(error) => Err(map_omq_error(error)),
            }
        })
    }

    #[napi]
    pub fn recv_routed_many_sync(
        &self,
        env: Env,
        max: u32,
        timeout_ms: Option<u32>,
    ) -> Result<Vec<NativeRoutedMessage>> {
        let max = max as usize;
        let mut out = Vec::with_capacity(max.min(512));
        self.with_socket_ref(|socket| {
            let received = match timeout_ms {
                Some(timeout_ms) => socket.recv_many_timeout_into(
                    max,
                    Duration::from_millis(timeout_ms.into()),
                    &mut out,
                ),
                None => socket.recv_many_into(max, &mut out),
            };
            match received {
                Ok(_) => out
                    .into_iter()
                    .map(|message| message_to_routed(&env, message))
                    .collect(),
                Err(omq_tokio::Error::Timeout | omq_tokio::Error::WouldBlock) => Ok(Vec::new()),
                Err(error) => Err(map_omq_error(error)),
            }
        })
    }

    #[napi]
    pub fn subscribe(&self, prefix: Uint8Array) -> Result<()> {
        let prefix = Bytes::copy_from_slice(prefix.as_ref());
        self.with_socket_ref(|socket| socket.subscribe(prefix).map_err(map_omq_error))
    }

    #[napi]
    pub fn unsubscribe(&self, prefix: Uint8Array) -> Result<()> {
        let prefix = Bytes::copy_from_slice(prefix.as_ref());
        self.with_socket_ref(|socket| socket.unsubscribe(prefix).map_err(map_omq_error))
    }

    #[napi]
    pub fn join(&self, group: Uint8Array) -> Result<()> {
        let group = Bytes::copy_from_slice(group.as_ref());
        self.with_socket_ref(|socket| socket.join(group).map_err(map_omq_error))
    }

    #[napi]
    pub fn leave(&self, group: Uint8Array) -> Result<()> {
        let group = Bytes::copy_from_slice(group.as_ref());
        self.with_socket_ref(|socket| socket.leave(group).map_err(map_omq_error))
    }

    #[napi]
    pub fn close(&self) -> Result<()> {
        self.inner.close_socket()
    }

    fn with_socket_ref<T>(
        &self,
        f: impl FnOnce(&omq_tokio::blocking::Socket) -> Result<T>,
    ) -> Result<T> {
        let socket = self.socket_clone()?;
        f(&socket)
    }

    fn socket_clone(&self) -> Result<omq_tokio::blocking::Socket> {
        self.inner.socket_clone()
    }
}

#[napi(js_name = "curveKeypair")]
pub fn curve_keypair() -> NativeCurveKeypair {
    let keypair = CurveKeypair::generate();
    NativeCurveKeypair {
        public_key: keypair.public.to_z85(),
        secret_key: keypair.secret.to_z85(),
    }
}

#[napi(js_name = "curvePublic")]
pub fn curve_public(secret_key: String) -> Result<String> {
    let secret = CurveSecretKey::from_z85(&secret_key).map_err(map_omq_error)?;
    Ok(secret.derive_public().to_z85())
}

#[napi(js_name = "nativeContextFromShareKey")]
pub fn native_context_from_share_key(env: Env, share_key: String) -> Result<NativeContext> {
    closes::watch_environment(&env)?;
    let share_key = u128::from_str_radix(&share_key, 16)
        .map_err(|_| napi_error("invalid native context share key"))?;
    let ctx = OmqContext::from_share_key(share_key)
        .ok_or_else(|| napi_error("native context share key not found"))?;
    Ok(NativeContext {
        inner: Arc::new(ContextState {
            share_key: ctx.share_key(),
            ctx: RwLock::new(Some(ctx)),
            sockets: Mutex::new(Vec::new()),
            closes: Arc::default(),
            closed: AtomicBool::new(false),
            owns_runtime: false,
        }),
    })
}

impl Drop for NativeSocket {
    fn drop(&mut self) {
        let _ = self.inner.close_in_background();
    }
}

fn parse_socket_type(name: &str) -> Result<SocketType> {
    let upper = name.to_ascii_uppercase();
    Ok(match upper.as_str() {
        "REQ" => SocketType::Req,
        "REP" => SocketType::Rep,
        "PUB" => SocketType::Pub,
        "SUB" => SocketType::Sub,
        "XPUB" => SocketType::XPub,
        "XSUB" => SocketType::XSub,
        "PUSH" => SocketType::Push,
        "PULL" => SocketType::Pull,
        "DEALER" => SocketType::Dealer,
        "ROUTER" => SocketType::Router,
        "PAIR" => SocketType::Pair,
        "CLIENT" => SocketType::Client,
        "SERVER" => SocketType::Server,
        "RADIO" => SocketType::Radio,
        "DISH" => SocketType::Dish,
        "SCATTER" => SocketType::Scatter,
        "GATHER" => SocketType::Gather,
        "CHANNEL" => SocketType::Channel,
        "PEER" => SocketType::Peer,
        "STREAM" => SocketType::Stream,
        _ => return Err(napi_error(format!("unknown socket type {name}"))),
    })
}

fn build_options(input: Option<NativeSocketOptions>) -> Result<Options> {
    let Some(input) = input else {
        return Ok(Options::default());
    };
    let mut options = Options::default();
    if let Some(identity) = input.identity {
        options = options.identity(Bytes::copy_from_slice(identity.as_ref()));
    }
    if let Some(hwm) = input.send_high_water_mark {
        options = options.send_hwm(hwm);
    }
    if let Some(hwm) = input.receive_high_water_mark {
        options = options.recv_hwm(hwm);
    }
    if let (Some(min), Some(max)) = (
        input.reconnect_initial_delay_ms,
        input.reconnect_max_delay_ms,
    ) {
        options = options.reconnect(ReconnectPolicy::Exponential {
            min: Duration::from_millis(min.into()),
            max: Duration::from_millis(max.into()),
        });
    } else if let Some(delay) = input.reconnect_initial_delay_ms {
        options = options.reconnect(ReconnectPolicy::Fixed(Duration::from_millis(delay.into())));
    }
    if let Some(linger_ms) = input.linger_ms {
        options = if linger_ms < 0 {
            options.linger_forever()
        } else {
            options.linger(Duration::from_millis(linger_ms as u64))
        };
    }
    if let Some(router_mandatory) = input.router_mandatory {
        options = options.router_mandatory(router_mandatory);
    }
    if let Some(conflate) = input.conflate {
        options = options.conflate(conflate);
    }
    if let Some(xpub_nodrop) = input.xpub_nodrop {
        options.xpub_nodrop = xpub_nodrop;
    }
    if let Some(xpub_verbose) = input.xpub_verbose {
        options = options.xpub_verbose(xpub_verbose);
    }
    if let Some(xpub_verboser) = input.xpub_verboser {
        options = options.xpub_verboser(xpub_verboser);
    }
    if let Some(parts) = input.max_message_parts {
        options = options.max_message_parts(optional_limit(parts));
    }
    if let Some(max) = input.max_peer_subscriptions {
        options = options.max_peer_subscriptions(optional_limit(max));
    }
    if let Some(on_mute) = input.on_mute {
        options = options.on_mute(parse_on_mute(&on_mute)?);
    }
    if let Some(profile) = input.workload_profile {
        options = options.workload_profile(parse_workload_profile(&profile)?);
    }
    if let Some(dict) = input.compression_dictionary {
        options = options.compression_dict(Bytes::copy_from_slice(dict.as_ref()));
    }
    if let Some(plain) = input.plain {
        if plain.server.unwrap_or(false) {
            let usernames = plain
                .usernames
                .ok_or_else(|| napi_error("PLAIN server usernames are required"))?;
            let passwords = plain
                .passwords
                .ok_or_else(|| napi_error("PLAIN server passwords are required"))?;
            if usernames.len() != passwords.len() {
                return Err(napi_error(
                    "PLAIN server username/password array lengths differ",
                ));
            }
            let credentials = usernames
                .into_iter()
                .zip(passwords)
                .map(|(username, password)| {
                    validate_plain_string("username", &username)?;
                    validate_plain_string("password", &password)?;
                    Ok((username, password))
                })
                .collect::<Result<Vec<_>>>()?;
            options = options.plain_server_credentials(credentials);
        } else {
            let username = plain
                .username
                .ok_or_else(|| napi_error("PLAIN client username is required"))?;
            let password = plain
                .password
                .ok_or_else(|| napi_error("PLAIN client password is required"))?;
            options = options.plain_client(username, password);
        }
    }
    if let Some(curve) = input.curve {
        let keypair = curve_keypair_from_z85(curve.public_key, curve.secret_key)?;
        if curve.server.unwrap_or(false) {
            options = options.curve_server(keypair);
        } else {
            let server_key = curve
                .server_key
                .ok_or_else(|| napi_error("curve.serverKey is required for CURVE clients"))?;
            let server_public = CurvePublicKey::from_z85(&server_key).map_err(map_omq_error)?;
            options = options.curve_client(keypair, server_public);
        }
    }
    options.validate().map_err(map_omq_error)?;
    Ok(options)
}

fn validate_plain_string(name: &str, value: &str) -> Result<()> {
    if value.len() > 255 {
        return Err(napi_error(format!(
            "PLAIN {name} length must be at most 255 bytes"
        )));
    }
    if !value.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(napi_error(format!(
            "PLAIN {name} must contain only ASCII VCHAR bytes"
        )));
    }
    Ok(())
}

fn curve_keypair_from_z85(public_key: String, secret_key: String) -> Result<CurveKeypair> {
    let public = CurvePublicKey::from_z85(&public_key).map_err(map_omq_error)?;
    let secret = CurveSecretKey::from_z85(&secret_key).map_err(map_omq_error)?;
    Ok(CurveKeypair { public, secret })
}

/// Negative means no limit.
fn optional_limit(value: i64) -> Option<usize> {
    usize::try_from(value).ok()
}

fn parse_on_mute(value: &str) -> Result<OnMute> {
    Ok(match value {
        "block" | "Block" | "BLOCK" => OnMute::Block,
        "dropNewest" | "drop-newest" | "DropNewest" | "DROP_NEWEST" => OnMute::DropNewest,
        "dropOldest" | "drop-oldest" | "DropOldest" | "DROP_OLDEST" => OnMute::DropOldest,
        _ => return Err(napi_error(format!("unknown onMute value {value}"))),
    })
}

fn parse_workload_profile(value: &str) -> Result<WorkloadProfile> {
    Ok(match value {
        "throughput" | "Throughput" | "THROUGHPUT" => WorkloadProfile::Throughput,
        "latency" | "Latency" | "LATENCY" => WorkloadProfile::Latency,
        _ => return Err(napi_error(format!("unknown workloadProfile value {value}"))),
    })
}

fn parse_endpoint(endpoint: &str) -> Result<Endpoint> {
    Endpoint::from_str(endpoint).map_err(map_omq_error)
}

fn message_from_parts(parts: Vec<Uint8Array>) -> Message {
    if parts.len() == 1 {
        return Message::from_slice(parts[0].as_ref());
    }
    Message::multipart(
        parts
            .into_iter()
            .map(|part| Bytes::copy_from_slice(part.as_ref())),
    )
}

fn message_to_arrays(env: &Env, message: Message) -> Result<Vec<Uint8Array>> {
    (0..message.len())
        .map(|index| {
            let part = message
                .part_slice(index)
                .expect("message part index checked");
            uint8_array_from_slice(env, part)
        })
        .collect()
}

fn message_to_raw(env: &Env, message: Message) -> Result<Either<Uint8Array, Vec<Uint8Array>>> {
    if message.len() == 1 {
        let part = message.part_slice(0).expect("message part index checked");
        return uint8_array_from_slice(env, part).map(Either::A);
    }
    message_to_arrays(env, message).map(Either::B)
}

fn message_to_routed(env: &Env, message: Message) -> Result<NativeRoutedMessage> {
    let routing_id = message
        .routing_id()
        .ok_or_else(|| napi_error("SERVER message is missing a routing ID"))?;
    Ok(NativeRoutedMessage {
        parts: message_to_arrays(env, message)?,
        routing_id,
    })
}

fn messages_to_packed(env: &Env, messages: Vec<Message>) -> Result<NativePackedMessages> {
    let mut total_bytes = 0usize;
    let mut total_parts = 0usize;
    for message in &messages {
        total_parts = total_parts
            .checked_add(message.len())
            .ok_or_else(|| napi_error("message batch has too many parts"))?;
        for index in 0..message.len() {
            let part = message
                .part_slice(index)
                .expect("message part index checked");
            total_bytes = total_bytes
                .checked_add(part.len())
                .ok_or_else(|| napi_error("message batch too large"))?;
        }
    }
    if total_bytes > u32::MAX as usize || total_parts > u32::MAX as usize {
        return Err(napi_error("message batch too large"));
    }

    let (data, data_ptr) = create_uint8_array(env, total_bytes)?;
    let (part_offsets, part_offsets_ptr) = create_uint32_array(env, total_parts)?;
    let (part_lengths, part_lengths_ptr) = create_uint32_array(env, total_parts)?;
    let (message_parts, message_parts_ptr) = create_uint32_array(env, messages.len())?;

    let data_slice = mut_slice_or_empty(data_ptr, total_bytes);
    let part_offsets_slice = mut_slice_or_empty(part_offsets_ptr, total_parts);
    let part_lengths_slice = mut_slice_or_empty(part_lengths_ptr, total_parts);
    let message_parts_slice = mut_slice_or_empty(message_parts_ptr, messages.len());

    let mut data_offset = 0usize;
    let mut part_index = 0usize;
    for (message_index, message) in messages.iter().enumerate() {
        message_parts_slice[message_index] = message.len() as u32;
        for index in 0..message.len() {
            let part = message
                .part_slice(index)
                .expect("message part index checked");
            part_offsets_slice[part_index] = data_offset as u32;
            part_lengths_slice[part_index] = part.len() as u32;
            data_slice[data_offset..data_offset + part.len()].copy_from_slice(part);
            data_offset += part.len();
            part_index += 1;
        }
    }

    Ok(NativePackedMessages {
        data,
        part_offsets,
        part_lengths,
        message_parts,
    })
}

fn create_uint8_array(env: &Env, len: usize) -> Result<(Uint8Array, *mut u8)> {
    let (arraybuffer, data) = create_arraybuffer(env, len)?;
    let value = create_typed_array(env, TypedArrayType::Uint8, len, arraybuffer)?;
    let array = unsafe { Uint8Array::from_napi_value(env.raw(), value)? };
    Ok((array, data.cast()))
}

fn uint8_array_from_slice(env: &Env, data: &[u8]) -> Result<Uint8Array> {
    let (array, dst) = create_uint8_array(env, data.len())?;
    if !data.is_empty() {
        unsafe { ptr::copy_nonoverlapping(data.as_ptr(), dst, data.len()) };
    }
    Ok(array)
}

fn create_uint32_array(env: &Env, len: usize) -> Result<(Uint32Array, *mut u32)> {
    let byte_len = len
        .checked_mul(mem::size_of::<u32>())
        .ok_or_else(|| napi_error("message batch too large"))?;
    let (arraybuffer, data) = create_arraybuffer(env, byte_len)?;
    let value = create_typed_array(env, TypedArrayType::Uint32, len, arraybuffer)?;
    let array = unsafe { Uint32Array::from_napi_value(env.raw(), value)? };
    Ok((array, data.cast()))
}

fn create_arraybuffer(env: &Env, byte_len: usize) -> Result<(sys::napi_value, *mut c_void)> {
    let mut arraybuffer = ptr::null_mut();
    let mut data = ptr::null_mut();
    let status =
        unsafe { sys::napi_create_arraybuffer(env.raw(), byte_len, &mut data, &mut arraybuffer) };
    check_napi_status(status, "create arraybuffer")?;
    Ok((arraybuffer, data))
}

fn create_typed_array(
    env: &Env,
    kind: TypedArrayType,
    len: usize,
    arraybuffer: sys::napi_value,
) -> Result<sys::napi_value> {
    let mut value = ptr::null_mut();
    let status = unsafe {
        sys::napi_create_typedarray(env.raw(), kind as i32, len, arraybuffer, 0, &mut value)
    };
    check_napi_status(status, "create typed array")?;
    Ok(value)
}

fn mut_slice_or_empty<T>(ptr: *mut T, len: usize) -> &'static mut [T] {
    if len == 0 {
        return &mut [];
    }
    unsafe { slice::from_raw_parts_mut(ptr, len) }
}

fn check_napi_status(status: i32, message: &str) -> Result<()> {
    if status == sys::Status::napi_ok {
        return Ok(());
    }
    Err(NapiError::new(Status::from(status), message.to_string()))
}

fn map_omq_error(error: omq_tokio::Error) -> NapiError {
    napi_error(error.to_string())
}

fn napi_error(message: impl Into<String>) -> NapiError {
    NapiError::new(Status::GenericFailure, message.into())
}
