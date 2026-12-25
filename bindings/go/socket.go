package omq

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Socket is a goroutine-safe OMQ socket handle.
type Socket struct {
	state      *socketState
	socketType SocketType
	owner      *Context
	ringSize   int
	overrun    OverrunPolicy
	cleanup    runtime.Cleanup
	optionsMu  sync.RWMutex
	options    SocketOptions
}

type socketState struct {
	handle         *nativeSocket
	owner          *contextState
	handleMu       sync.RWMutex
	nativeMu       sync.Mutex
	activeCancelMu sync.Mutex
	activeCancel   *nativeCancel
	closed         atomic.Bool
	ops            chan socketOp
	ownerDone      chan struct{}
	closeDone      chan struct{}
	closeOnce      sync.Once
	closeErr       error
	authMu         sync.Mutex
	authIDs        []uint64
	// closing ends when Close starts, so waits on the owner goroutine end.
	closing     context.Context
	stopClosing context.CancelFunc
	// pendingSendRing is a send ring a Run left behind while its worker hands
	// the last messages to the socket. Only the owner goroutine touches it.
	pendingSendRing *sendRing
}

type socketOpKind uint8

const (
	socketOpFunc socketOpKind = iota
	socketOpBind
	socketOpConnect
	socketOpUnbind
	socketOpDisconnect
	socketOpSend
	socketOpSendBatch
	socketOpRecv
	socketOpRecvInto
	socketOpRecvWait
	socketOpRecvIntoWait
	socketOpSendWait
	socketOpSubscribe
	socketOpUnsubscribe
	socketOpJoin
	socketOpLeave
	socketOpClose
	socketOpRun
)

// movesMessage reports whether an op whose context ends while it runs may have
// taken or sent a message, so that the caller has to wait for its result.
func (k socketOpKind) movesMessage() bool {
	switch k {
	case socketOpSend, socketOpSendWait, socketOpRecvWait, socketOpRecvIntoWait:
		return true
	default:
		return false
	}
}

type socketOp struct {
	kind          socketOpKind
	fn            func(*nativeSocket) (any, error)
	endpoint      string
	msg           Message
	messages      []Message
	buffer        []byte
	data          []byte
	linger        time.Duration
	useConfigured bool
	ctx           context.Context
	run           func(*BoundSocket) error
	socketType    SocketType
	ringSize      int
	call          *socketCall
}

type socketCall struct {
	resp    chan socketResult
	started atomic.Bool
}

type socketResult struct {
	value   any
	message Message
	text    string
	count   int
	monitor *nativeMonitor
	err     error
}

func newSocket(
	handle *nativeSocket,
	socketType SocketType,
	owner *Context,
	ownerState *contextState,
	ringSize int,
	overrun OverrunPolicy,
) *Socket {
	closing, stopClosing := context.WithCancel(context.Background())
	state := &socketState{
		handle:      handle,
		owner:       ownerState,
		ops:         make(chan socketOp, 1024),
		ownerDone:   make(chan struct{}),
		closeDone:   make(chan struct{}),
		closing:     closing,
		stopClosing: stopClosing,
	}
	socket := &Socket{
		state:      state,
		socketType: socketType,
		owner:      owner,
		ringSize:   ringSize,
		overrun:    overrun,
	}
	socket.cleanup = runtime.AddCleanup(socket, cleanupSocketState, state)
	go state.ownerLoop()
	return socket
}

var socketCallPool = sync.Pool{
	New: func() any {
		return &socketCall{resp: make(chan socketResult, 1)}
	},
}

func (s *socketState) ownerLoop() {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer close(s.ownerDone)

	handle := s.handle
	for op := range s.ops {
		op.call.started.Store(true)
		s.nativeMu.Lock()
		result := runSocketOp(s, handle, op)
		s.nativeMu.Unlock()
		op.call.resp <- result
		// Senders may race with close, so ops is never closed: the close
		// op ends the loop, and later callers see ownerDone.
		if op.kind == socketOpClose {
			break
		}
	}
	if handle != nil {
		s.nativeMu.Lock()
		s.handleMu.Lock()
		socketFreeNative(handle)
		s.handle = nil
		s.handleMu.Unlock()
		s.nativeMu.Unlock()
	}
}

func runSocketOp(state *socketState, handle *nativeSocket, op socketOp) socketResult {
	if err := socketOpContextErr(op); err != nil {
		return socketResult{err: err}
	}
	switch op.kind {
	case socketOpFunc:
		value, err := op.fn(handle)
		return socketResult{value: value, err: err}
	case socketOpBind:
		var text string
		var err error
		if timeoutMillis, ok := socketOpTimeoutMillis(op); ok {
			text, err = socketBindTimeoutNative(handle, op.endpoint, timeoutMillis)
		} else {
			text, err = socketBindNative(handle, op.endpoint)
		}
		return socketResult{text: text, err: err}
	case socketOpConnect:
		if timeoutMillis, ok := socketOpTimeoutMillis(op); ok {
			return socketResult{err: socketConnectTimeoutNative(handle, op.endpoint, timeoutMillis)}
		}
		return socketResult{err: socketConnectNative(handle, op.endpoint)}
	case socketOpUnbind:
		return socketResult{err: socketUnbindNative(handle, op.endpoint)}
	case socketOpDisconnect:
		return socketResult{err: socketDisconnectNative(handle, op.endpoint)}
	case socketOpSend:
		if err := state.settleSendRing(op.ctx, false); err != nil {
			return socketResult{err: err}
		}
		return socketResult{err: socketMessageSendNative(handle, op.msg)}
	case socketOpSendBatch:
		if err := state.settleSendRing(op.ctx, false); err != nil {
			return socketResult{err: err}
		}
		count, err := socketMessagesTrySendNative(handle, op.messages)
		return socketResult{count: count, err: err}
	case socketOpRecv:
		msg, err := socketMessageRecvNative(handle)
		return socketResult{message: msg, err: err}
	case socketOpRecvInto:
		count, err := socketMessageRecvIntoNative(handle, op.buffer)
		return socketResult{count: count, err: err}
	case socketOpRecvWait:
		return runCancelableRecvOp(state, handle, op, false)
	case socketOpRecvIntoWait:
		return runCancelableRecvOp(state, handle, op, true)
	case socketOpSendWait:
		if err := state.settleSendRing(op.ctx, true); err != nil {
			return socketResult{err: err}
		}
		return runCancelableSendOp(state, handle, op)
	case socketOpSubscribe:
		return socketResult{err: socketSubscribeNative(handle, op.data)}
	case socketOpUnsubscribe:
		return socketResult{err: socketUnsubscribeNative(handle, op.data)}
	case socketOpJoin:
		return socketResult{err: socketJoinNative(handle, op.data)}
	case socketOpLeave:
		return socketResult{err: socketLeaveNative(handle, op.data)}
	case socketOpClose:
		state.closeSendRing(op.linger)
		return socketResult{err: socketCloseNative(handle, op.linger, op.useConfigured)}
	case socketOpRun:
		ctx := op.ctx
		if ctx == nil {
			ctx = context.Background()
		}
		cancel := cancelNewNative()
		if cancel == nil {
			return socketResult{err: &Error{Err: "run cancellation allocation failed"}}
		}
		cancelRegisterCurrentNative(cancel)
		cancelDone := make(chan struct{})
		stopCancel := context.AfterFunc(ctx, func() {
			cancelNative(cancel)
			close(cancelDone)
		})
		bound := &BoundSocket{
			state:      state,
			handle:     handle,
			socketType: op.socketType,
			ringSize:   op.ringSize,
			ctx:        ctx,
			cancel:     cancel,
		}
		err := op.run(bound)
		if !stopCancel() {
			<-cancelDone
		}
		closeErr := bound.close()
		cancelFreeNative(cancel)
		if err != nil {
			return socketResult{err: err}
		}
		return socketResult{err: closeErr}
	default:
		return socketResult{err: &ConfigError{Err: "unknown socket op"}}
	}
}

func runCancelableRecvOp(
	state *socketState,
	handle *nativeSocket,
	op socketOp,
	into bool,
) socketResult {
	cancel := cancelNewNative()
	if cancel == nil {
		return socketResult{err: &Error{Err: "receive cancellation allocation failed"}}
	}
	state.setActiveCancel(cancel)
	defer func() {
		state.clearActiveCancel(cancel)
		cancelFreeNative(cancel)
	}()

	if state.closed.Load() {
		cancelNative(cancel)
	}
	cancelRegisterCurrentNative(cancel)
	cancelDone := make(chan struct{})
	stopCancel := context.AfterFunc(op.ctx, func() {
		cancelNative(cancel)
		close(cancelDone)
	})

	var result socketResult
	if into {
		count, err := socketMessageRecvIntoCancelableNative(handle, cancel, op.buffer)
		result = socketResult{count: count, err: err}
	} else {
		msg, err := socketMessageRecvCancelableNative(handle, cancel)
		result = socketResult{message: msg, err: err}
	}
	if !stopCancel() {
		<-cancelDone
	}
	if errors.Is(result.err, ErrCanceled) {
		if err := socketOpContextErr(op); err != nil {
			result.err = err
		} else if state.closed.Load() {
			result.err = ErrClosed
		}
	}
	return result
}

func runCancelableSendOp(state *socketState, handle *nativeSocket, op socketOp) socketResult {
	cancel := cancelNewNative()
	if cancel == nil {
		return socketResult{err: &Error{Err: "send cancellation allocation failed"}}
	}
	state.setActiveCancel(cancel)
	defer func() {
		state.clearActiveCancel(cancel)
		cancelFreeNative(cancel)
	}()

	if state.closed.Load() {
		cancelNative(cancel)
	}
	cancelDone := make(chan struct{})
	stopCancel := context.AfterFunc(op.ctx, func() {
		cancelNative(cancel)
		close(cancelDone)
	})
	err := socketMessageSendCancelableNative(handle, cancel, op.msg)
	if !stopCancel() {
		<-cancelDone
	}
	if errors.Is(err, ErrCanceled) {
		if ctxErr := socketOpContextErr(op); ctxErr != nil {
			err = ctxErr
		} else if state.closed.Load() {
			err = ErrClosed
		}
	}
	return socketResult{err: err}
}

func (s *Socket) call(ctx context.Context, allowClosed bool, fn func(*nativeSocket) (any, error)) (value any, err error) {
	state := s.stateOrNil()
	if state == nil {
		return nil, ErrClosed
	}
	result, err := state.do(ctx, allowClosed, socketOp{kind: socketOpFunc, fn: fn})
	if err != nil {
		return nil, err
	}
	return result.value, result.err
}

func (s *socketState) do(ctx context.Context, allowClosed bool, op socketOp) (result socketResult, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil || s.ops == nil {
		return socketResult{}, ErrClosed
	}
	if !allowClosed && s.closed.Load() {
		return socketResult{}, ErrClosed
	}
	if op.ctx == nil {
		op.ctx = ctx
	}
	defer func() {
		if recover() != nil {
			result = socketResult{}
			err = ErrClosed
		}
	}()

	call := socketCallPool.Get().(*socketCall)
	call.started.Store(false)
	op.call = call
	putCall := true
	defer func() {
		if putCall {
			socketCallPool.Put(call)
		}
	}()
	select {
	case s.ops <- op:
	case <-s.ownerDone:
		return socketResult{}, ErrClosed
	case <-ctx.Done():
		return socketResult{}, errFromContext(ctx)
	}
	select {
	case result := <-call.resp:
		return result, result.err
	case <-s.ownerDone:
		return afterOwnerDone(call, &putCall)
	case <-ctx.Done():
		if call.started.Load() && op.kind.movesMessage() {
			select {
			case result := <-call.resp:
				return result, result.err
			case <-s.ownerDone:
				return afterOwnerDone(call, &putCall)
			}
		}
		putCall = false
		return socketResult{}, errFromContext(ctx)
	}
}

// afterOwnerDone returns the owner's answer to call, which it sends before
// exiting, or ErrClosed for an op it never ran.
func afterOwnerDone(call *socketCall, putCall *bool) (socketResult, error) {
	select {
	case result := <-call.resp:
		return result, result.err
	default:
		*putCall = false
		return socketResult{}, ErrClosed
	}
}

func (s *socketState) doDirect(ctx context.Context, op socketOp) (socketResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return socketResult{}, ErrClosed
	}
	if op.ctx == nil {
		op.ctx = ctx
	}

	s.nativeMu.Lock()
	defer s.nativeMu.Unlock()
	if s.closed.Load() || s.handle == nil {
		return socketResult{}, ErrClosed
	}
	result := runSocketOp(s, s.handle, op)
	return result, result.err
}

func (s *Socket) doData(ctx context.Context, op socketOp) (socketResult, error) {
	state := s.stateOrNil()
	if state == nil {
		return socketResult{}, ErrClosed
	}
	if s.hasThreadNeutralDataPath() {
		return state.doDirect(ctx, op)
	}
	return state.do(ctx, false, op)
}

func (s *Socket) hasThreadNeutralDataPath() bool {
	// REQ/REP routes do not use the caller-affine ProducerOwner path. Their
	// native calls can move between OS threads as long as they stay serialized.
	return s != nil && (s.socketType == Req || s.socketType == Rep)
}

func (s *socketState) setActiveCancel(cancel *nativeCancel) {
	s.activeCancelMu.Lock()
	s.activeCancel = cancel
	s.activeCancelMu.Unlock()
}

func (s *socketState) clearActiveCancel(cancel *nativeCancel) {
	s.activeCancelMu.Lock()
	if s.activeCancel == cancel {
		s.activeCancel = nil
	}
	s.activeCancelMu.Unlock()
}

// settleSendRing waits until the send ring a Run left behind has handed its
// last messages to the socket, so later sends can't overtake them. Without
// wait, it returns ErrAgain while that ring still holds messages.
func (s *socketState) settleSendRing(ctx context.Context, wait bool) error {
	ring := s.pendingSendRing
	if ring == nil {
		return nil
	}
	if !ring.finished() {
		if !wait {
			return ErrAgain
		}
		waitCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(s.closing, cancel)
		defer stop()
		if err := ring.waitFinished(waitCtx); err != nil {
			if s.closed.Load() {
				return ErrClosed
			}
			return err
		}
	}

	s.pendingSendRing = nil
	return ring.free()
}

// closeSendRing gives the send ring a Run left behind until linger ends to
// hand its last messages to the socket, then drops the rest. A negative
// linger waits forever.
func (s *socketState) closeSendRing(linger time.Duration) {
	ring := s.pendingSendRing
	if ring == nil {
		return
	}
	s.pendingSendRing = nil

	ctx := context.Background()
	if linger >= 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, linger)
		defer cancel()
	}
	_ = ring.waitFinished(ctx)
	_ = ring.free()
}

// cancelActive cancels while holding activeCancelMu: the owner clears the
// handle under the same lock before freeing it, so a receive that returns
// meanwhile can't free it under this call.
func (s *socketState) cancelActive() {
	s.activeCancelMu.Lock()
	defer s.activeCancelMu.Unlock()
	if s.activeCancel != nil {
		cancelNative(s.activeCancel)
	}
}

// Bind binds this socket to an endpoint and returns the bound endpoint.
func (s *Socket) Bind(endpoint string) (string, error) {
	return s.BindContext(context.Background(), endpoint)
}

// BindContext binds this socket to an endpoint and returns the bound endpoint.
func (s *Socket) BindContext(ctx context.Context, endpoint string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	state := s.stateOrNil()
	if state == nil {
		return "", ErrClosed
	}
	result, err := state.do(ctx, false, socketOp{kind: socketOpBind, endpoint: endpoint})
	if err != nil {
		return "", err
	}
	keepAlive(s)
	return result.text, nil
}

// Connect connects this socket to an endpoint.
func (s *Socket) Connect(endpoint string) error {
	return s.ConnectContext(context.Background(), endpoint)
}

// ConnectContext connects this socket to an endpoint.
func (s *Socket) ConnectContext(ctx context.Context, endpoint string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	state := s.stateOrNil()
	if state == nil {
		return ErrClosed
	}
	_, err := state.do(ctx, false, socketOp{kind: socketOpConnect, endpoint: endpoint})
	keepAlive(s)
	return err
}

// Unbind removes a previously bound endpoint.
func (s *Socket) Unbind(endpoint string) error {
	state := s.stateOrNil()
	if state == nil {
		return ErrClosed
	}
	_, err := state.do(context.Background(), false, socketOp{kind: socketOpUnbind, endpoint: endpoint})
	keepAlive(s)
	return err
}

// Disconnect removes a previously connected endpoint.
func (s *Socket) Disconnect(endpoint string) error {
	state := s.stateOrNil()
	if state == nil {
		return ErrClosed
	}
	_, err := state.do(context.Background(), false, socketOp{kind: socketOpDisconnect, endpoint: endpoint})
	keepAlive(s)
	return err
}

// Send sends a message, waiting until ctx is done or the socket accepts it.
func (s *Socket) Send(ctx context.Context, msg Message) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := errFromContext(ctx); err != nil {
		return err
	}
	err := s.trySend(ctx, msg)
	if !errors.Is(err, ErrAgain) {
		return err
	}
	_, err = s.doData(ctx, socketOp{kind: socketOpSendWait, msg: msg})
	keepAlive(s)
	return err
}

// TrySend sends a message without waiting for queue capacity.
func (s *Socket) TrySend(msg Message) error {
	return s.trySend(context.Background(), msg)
}

func (s *Socket) trySend(ctx context.Context, msg Message) error {
	_, err := s.doData(ctx, socketOp{kind: socketOpSend, msg: msg})
	keepAlive(s)
	return err
}

func (s *Socket) trySendBatch(messages []Message) (int, error) {
	state := s.stateOrNil()
	if state == nil {
		return 0, ErrClosed
	}
	result, err := state.do(context.Background(), false, socketOp{kind: socketOpSendBatch, messages: messages})
	if err != nil {
		return 0, err
	}
	keepAlive(s)
	return result.count, nil
}

// SendTimeout sends a message with libzmq-style timeout semantics.
func (s *Socket) SendTimeout(msg Message, timeout time.Duration) error {
	if timeout == 0 {
		return s.TrySend(msg)
	}
	if timeout < 0 {
		return s.Send(context.Background(), msg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.Send(ctx, msg)
}

// Recv receives the next complete message.
func (s *Socket) Recv(ctx context.Context) (Message, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := errFromContext(ctx); err != nil {
		return Message{}, err
	}
	msg, err := s.recvWait(ctx)
	if err != nil {
		return Message{}, err
	}
	return msg, nil
}

// RecvInto receives a single-part message into dst.
func (s *Socket) RecvInto(ctx context.Context, dst []byte) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := errFromContext(ctx); err != nil {
		return 0, err
	}
	n, err := s.recvIntoWait(ctx, dst)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// TryRecv receives one message without waiting.
func (s *Socket) TryRecv() (Message, error) {
	return s.tryRecv(context.Background())
}

func (s *Socket) tryRecv(ctx context.Context) (Message, error) {
	result, err := s.doData(ctx, socketOp{kind: socketOpRecv})
	if err != nil {
		return Message{}, err
	}
	keepAlive(s)
	return result.message, nil
}

func (s *Socket) recvWait(ctx context.Context) (Message, error) {
	result, err := s.doData(ctx, socketOp{kind: socketOpRecvWait})
	if err != nil {
		return Message{}, err
	}
	keepAlive(s)
	return result.message, nil
}

// TryRecvInto receives one single-part message into dst without waiting.
func (s *Socket) TryRecvInto(dst []byte) (int, error) {
	return s.tryRecvInto(context.Background(), dst)
}

func (s *Socket) tryRecvInto(ctx context.Context, dst []byte) (int, error) {
	result, err := s.doData(ctx, socketOp{kind: socketOpRecvInto, buffer: dst})
	if err != nil {
		return 0, err
	}
	keepAlive(s)
	return result.count, nil
}

func (s *Socket) recvIntoWait(ctx context.Context, dst []byte) (int, error) {
	result, err := s.doData(ctx, socketOp{kind: socketOpRecvIntoWait, buffer: dst})
	if err != nil {
		return 0, err
	}
	keepAlive(s)
	return result.count, nil
}

// RecvTimeout receives one message with libzmq-style timeout semantics.
func (s *Socket) RecvTimeout(timeout time.Duration) (Message, error) {
	if timeout == 0 {
		return s.TryRecv()
	}
	if timeout < 0 {
		return s.Recv(context.Background())
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.Recv(ctx)
}

// RecvIntoTimeout receives one single-part message into dst with timeout semantics.
func (s *Socket) RecvIntoTimeout(dst []byte, timeout time.Duration) (int, error) {
	if timeout == 0 {
		return s.TryRecvInto(dst)
	}
	if timeout < 0 {
		return s.RecvInto(context.Background(), dst)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.RecvInto(ctx, dst)
}

// Subscribe adds a SUB prefix.
func (s *Socket) Subscribe(prefix []byte) error {
	state := s.stateOrNil()
	if state == nil {
		return ErrClosed
	}
	_, err := state.do(context.Background(), false, socketOp{kind: socketOpSubscribe, data: prefix})
	keepAlive(s)
	return err
}

// SubscribeString adds a SUB prefix from a string.
func (s *Socket) SubscribeString(prefix string) error {
	return s.Subscribe([]byte(prefix))
}

// Unsubscribe removes a SUB prefix.
func (s *Socket) Unsubscribe(prefix []byte) error {
	state := s.stateOrNil()
	if state == nil {
		return ErrClosed
	}
	_, err := state.do(context.Background(), false, socketOp{kind: socketOpUnsubscribe, data: prefix})
	keepAlive(s)
	return err
}

// UnsubscribeString removes a SUB prefix from a string.
func (s *Socket) UnsubscribeString(prefix string) error {
	return s.Unsubscribe([]byte(prefix))
}

// Join adds a DISH group.
func (s *Socket) Join(group []byte) error {
	state := s.stateOrNil()
	if state == nil {
		return ErrClosed
	}
	_, err := state.do(context.Background(), false, socketOp{kind: socketOpJoin, data: group})
	keepAlive(s)
	return err
}

// JoinString adds a DISH group from a string.
func (s *Socket) JoinString(group string) error {
	return s.Join([]byte(group))
}

// Leave removes a DISH group.
func (s *Socket) Leave(group []byte) error {
	state := s.stateOrNil()
	if state == nil {
		return ErrClosed
	}
	_, err := state.do(context.Background(), false, socketOp{kind: socketOpLeave, data: group})
	keepAlive(s)
	return err
}

// LeaveString removes a DISH group from a string.
func (s *Socket) LeaveString(group string) error {
	return s.Leave([]byte(group))
}

// WaitConnected waits until at least minPeers are connected.
func (s *Socket) WaitConnected(ctx context.Context, minPeers int) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var last int
	for i := 0; ; i++ {
		if err := errFromContext(ctx); err != nil {
			return last, err
		}
		count, err := s.waitConnectedOnce(ctx, minPeers)
		if err == nil {
			return count, nil
		}
		if !errors.Is(err, ErrTimeout) {
			return count, err
		}
		last = count
		if err := waitRetry(ctx, i); err != nil {
			return last, err
		}
	}
}

// WaitConnectedTimeout waits until at least minPeers are connected.
func (s *Socket) WaitConnectedTimeout(minPeers int, timeout time.Duration) (int, error) {
	if timeout == 0 {
		return s.waitConnectedOnce(context.Background(), minPeers)
	}
	if timeout < 0 {
		return s.WaitConnected(context.Background(), minPeers)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.WaitConnected(ctx, minPeers)
}

func (s *Socket) waitConnectedOnce(ctx context.Context, minPeers int) (int, error) {
	value, err := s.call(ctx, false, func(handle *nativeSocket) (any, error) {
		return socketWaitConnectedNative(handle, minPeers, 0)
	})
	if err != nil {
		return 0, err
	}
	return value.(int), nil
}

// WaitSubscribed waits until at least minSubscriptions are visible.
func (s *Socket) WaitSubscribed(ctx context.Context, minSubscriptions uint64) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var last uint64
	for i := 0; ; i++ {
		if err := errFromContext(ctx); err != nil {
			return last, err
		}
		count, err := s.waitSubscribedOnce(ctx, minSubscriptions)
		if err == nil {
			return count, nil
		}
		if !errors.Is(err, ErrTimeout) {
			return count, err
		}
		last = count
		if err := waitRetry(ctx, i); err != nil {
			return last, err
		}
	}
}

// WaitSubscribedTimeout waits until at least minSubscriptions are visible.
func (s *Socket) WaitSubscribedTimeout(minSubscriptions uint64, timeout time.Duration) (uint64, error) {
	if timeout == 0 {
		return s.waitSubscribedOnce(context.Background(), minSubscriptions)
	}
	if timeout < 0 {
		return s.WaitSubscribed(context.Background(), minSubscriptions)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.WaitSubscribed(ctx, minSubscriptions)
}

func (s *Socket) waitSubscribedOnce(ctx context.Context, minSubscriptions uint64) (uint64, error) {
	value, err := s.call(ctx, false, func(handle *nativeSocket) (any, error) {
		return socketWaitSubscribedNative(handle, minSubscriptions, 0)
	})
	if err != nil {
		return 0, err
	}
	return value.(uint64), nil
}

// Close closes the socket using configured linger.
func (s *Socket) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	state := s.stateOrNil()
	if state == nil {
		return nil
	}
	err := state.close(ctx, socketOp{kind: socketOpClose, useConfigured: true, linger: s.configuredLinger()})
	s.cleanup.Stop()
	keepAlive(s)
	return err
}

// configuredLinger returns the linger Close uses, negative for forever.
func (s *Socket) configuredLinger() time.Duration {
	options := s.Options()
	if options.LingerNever {
		return -1
	}
	return options.Linger.Value
}

// CloseLinger closes the socket with an explicit linger.
func (s *Socket) CloseLinger(ctx context.Context, linger time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	state := s.stateOrNil()
	if state == nil {
		return nil
	}
	err := state.close(ctx, socketOp{kind: socketOpClose, linger: linger})
	s.cleanup.Stop()
	keepAlive(s)
	return err
}

// Type returns this socket's type.
func (s *Socket) Type() SocketType {
	if s == nil {
		return 0
	}
	return s.socketType
}

// Options returns a copy of options configured through OMQ.go.
func (s *Socket) Options() SocketOptions {
	if s == nil {
		return SocketOptions{}
	}
	s.optionsMu.RLock()
	defer s.optionsMu.RUnlock()
	return cloneSocketOptions(s.options)
}

// Run executes fn on the socket owner goroutine. It is meant for one
// long-running hot loop per socket, not for a call per message.
//
// NOTE: BoundSocket receives read ahead up to 512 messages into a ring. When
// Run returns, messages the ring took but fn didn't read are dropped, as on
// close. Sends fn queued are kept and still go out.
func (s *Socket) Run(ctx context.Context, fn func(*BoundSocket) error) error {
	if fn == nil {
		return &ConfigError{Err: "nil socket run function"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	state := s.stateOrNil()
	if state == nil {
		return ErrClosed
	}
	_, err := state.do(ctx, false, socketOp{
		kind:       socketOpRun,
		ctx:        ctx,
		run:        fn,
		socketType: s.socketType,
		ringSize:   s.ringSize,
	})
	keepAlive(s)
	return err
}

func cleanupSocketState(state *socketState) {
	if state == nil {
		return
	}
	go func() {
		_ = state.close(context.Background(), socketOp{kind: socketOpClose, useConfigured: true})
	}()
}

func (s *socketState) close(ctx context.Context, op socketOp) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.closeOnce.Do(func() {
		s.startClose(op)
	})
	return s.waitClose(ctx)
}

func (s *socketState) startClose(op socketOp) {
	s.closed.Store(true)
	s.stopClosing()
	s.cancelActive()
	go func() {
		_, err := s.do(context.Background(), true, op)
		<-s.ownerDone
		s.releaseAuthCallbacks()
		if s.owner != nil {
			s.owner.removeSocket(s)
		}
		s.closeErr = err
		close(s.closeDone)
	}()
}

func (s *socketState) waitClose(ctx context.Context) error {
	select {
	case <-s.closeDone:
		return s.closeErr
	case <-ctx.Done():
		return errFromContext(ctx)
	}
}

func socketOpContextErr(op socketOp) error {
	if op.ctx == nil {
		return nil
	}
	return errFromContext(op.ctx)
}

func socketOpTimeoutMillis(op socketOp) (int64, bool) {
	if op.ctx == nil {
		return 0, false
	}
	deadline, ok := op.ctx.Deadline()
	if !ok {
		return 0, false
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return 0, true
	}
	millis := remaining.Milliseconds()
	if millis == 0 {
		millis = 1
	}
	return millis, true
}

func (s *Socket) stateOrNil() *socketState {
	if s == nil {
		return nil
	}
	return s.state
}

func (s *Socket) noFinalizer() {
	if s == nil {
		return
	}
	s.cleanup.Stop()
	keepAlive(s)
}

func (s *Socket) addAuthCallback(id uint64) {
	state := s.stateOrNil()
	if state == nil {
		return
	}
	state.addAuthCallback(id)
}

func (s *socketState) addAuthCallback(id uint64) {
	s.authMu.Lock()
	s.authIDs = append(s.authIDs, id)
	s.authMu.Unlock()
}

func (s *socketState) releaseAuthCallbacks() {
	s.authMu.Lock()
	ids := s.authIDs
	s.authIDs = nil
	s.authMu.Unlock()
	for _, id := range ids {
		unregisterAuthCallback(id)
	}
}

func (s *Socket) recordOption(record func(*SocketOptions)) {
	if record == nil || s == nil {
		return
	}
	s.optionsMu.Lock()
	record(&s.options)
	s.optionsMu.Unlock()
}

func (s *Socket) nativeHandle() (*nativeSocket, error) {
	state := s.stateOrNil()
	if state == nil || state.closed.Load() {
		return nil, ErrClosed
	}
	state.handleMu.RLock()
	defer state.handleMu.RUnlock()
	if state.handle == nil {
		return nil, ErrClosed
	}
	return state.handle, nil
}

func cloneSocketOptions(options SocketOptions) SocketOptions {
	options.Identity.Value = append([]byte(nil), options.Identity.Value...)
	options.CompressionDict.Value = append([]byte(nil), options.CompressionDict.Value...)
	return options
}

// BoundSocket is a socket handle valid only inside Socket.Run.
type BoundSocket struct {
	state      *socketState
	handle     *nativeSocket
	socketType SocketType
	ringSize   int
	ctx        context.Context
	cancel     *nativeCancel
	closed     atomic.Bool
	sendRing   *sendRing
	recvRing   *recvRing
}

// Context returns the Run context.
func (s *BoundSocket) Context() context.Context {
	if s == nil || s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

// Send sends a message from the owner goroutine.
func (s *BoundSocket) Send(ctx context.Context, msg Message) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if err := s.state.settleSendRing(ctx, true); err != nil {
		return err
	}
	for i := 0; ; i++ {
		if err := errFromContext(ctx); err != nil {
			return err
		}
		if err := s.ensureOpen(); err != nil {
			return err
		}
		handled, err := s.trySendRing(msg)
		if !handled {
			err = socketMessageSendNative(s.handle, msg)
			if errors.Is(err, ErrAgain) {
				return sendCancelableNative(ctx, s.handle, msg)
			}
			return err
		}
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrAgain) {
			return err
		}
		if err := s.waitSendRing(ctx, i, msg); err != nil {
			return err
		}
	}
}

// waitSendRing waits until trySendRing may succeed. A message that goes to the
// socket directly waits until the socket has taken every earlier one. Others
// yield a few times, then park until the send ring has space.
func (s *BoundSocket) waitSendRing(ctx context.Context, iteration int, msg Message) error {
	if !fitsSendRing(msg.partsView()) {
		return s.sendRing.waitSubmitted(ctx)
	}
	if iteration < sendRingSpinLimit {
		runtime.Gosched()
		return errFromContext(ctx)
	}
	return s.sendRing.waitSpace(ctx, s.sendRing.cachedHead)
}

// TrySend sends without waiting from the owner goroutine.
func (s *BoundSocket) TrySend(msg Message) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if err := s.state.settleSendRing(s.Context(), false); err != nil {
		return err
	}
	handled, err := s.trySendRing(msg)
	if handled {
		return err
	}
	return socketMessageSendNative(s.handle, msg)
}

// SendBlocking sends using the Run context until accepted or canceled.
func (s *BoundSocket) SendBlocking(msg Message) error {
	ctx := s.Context()
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return s.Send(ctx, msg)
}

// RecvInto receives a single-part message into dst.
func (s *BoundSocket) RecvInto(ctx context.Context, dst []byte) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := errFromContext(ctx); err != nil {
		return 0, err
	}
	n, err := s.TryRecvInto(dst)
	if !errors.Is(err, ErrAgain) {
		return n, err
	}
	ring, err := s.ensureRecvRing()
	if err != nil {
		return 0, err
	}
	// The owner goroutine is locked to its OS thread, so the cancel handle
	// registered here wakes the native wait below.
	cancel := cancelNewNative()
	if cancel == nil {
		return 0, &Error{Err: "receive cancellation allocation failed"}
	}
	defer cancelFreeNative(cancel)
	cancelRegisterCurrentNative(cancel)
	cancelDone := make(chan struct{})
	stopCancel := context.AfterFunc(ctx, func() {
		cancelNative(cancel)
		close(cancelDone)
	})
	defer func() {
		if !stopCancel() {
			<-cancelDone
		}
	}()
	for {
		n, err := ring.recvIntoCancelable(dst, cancel)
		if err == nil {
			return n, nil
		}
		if errors.Is(err, ErrCanceled) {
			if ctxErr := errFromContext(ctx); ctxErr != nil {
				return 0, ctxErr
			}
		}
		if !errors.Is(err, ErrAgain) {
			return 0, err
		}
	}
}

// TryRecvInto receives a single-part message into dst without waiting.
func (s *BoundSocket) TryRecvInto(dst []byte) (int, error) {
	if err := s.ensureOpen(); err != nil {
		return 0, err
	}
	ring, err := s.ensureRecvRing()
	if err != nil {
		return 0, err
	}
	return ring.tryRecvInto(dst)
}

// RecvIntoBlocking receives into dst using the Run context.
func (s *BoundSocket) RecvIntoBlocking(dst []byte) (int, error) {
	ctx := s.Context()
	ring, err := s.ensureRecvRing()
	if err != nil {
		return 0, err
	}
	for {
		if err := errFromContext(ctx); err != nil {
			return 0, err
		}
		n, err := ring.recvIntoCancelable(dst, s.cancel)
		if err == nil {
			return n, nil
		}
		if errors.Is(err, ErrCanceled) {
			if ctxErr := errFromContext(ctx); ctxErr != nil {
				return 0, ctxErr
			}
		}
		if !errors.Is(err, ErrAgain) {
			return 0, err
		}
	}
}

// RecvIntoTimeout receives a single-part message into dst with timeout semantics.
func (s *BoundSocket) RecvIntoTimeout(dst []byte, timeout time.Duration) (int, error) {
	if timeout == 0 {
		return s.TryRecvInto(dst)
	}
	if timeout < 0 {
		return s.RecvIntoBlocking(dst)
	}
	ctx := s.Context()
	if err := errFromContext(ctx); err != nil {
		return 0, err
	}
	recvCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return s.RecvInto(recvCtx, dst)
}

func (s *BoundSocket) ensureOpen() error {
	if s == nil || s.handle == nil || s.closed.Load() {
		return ErrClosed
	}
	return nil
}

// trySendRing sends msg through the send ring. It returns false if the caller
// has to send msg to the socket directly, and ErrAgain while the ring has no
// space or still holds messages that a direct send would overtake.
func (s *BoundSocket) trySendRing(msg Message) (bool, error) {
	if s.socketType != Push && s.socketType != Scatter {
		return false, nil
	}
	parts := msg.partsView()
	if !fitsSendRing(parts) {
		if s.sendRing == nil {
			return false, nil
		}
		err := s.sendRing.trySubmitted()
		return err != nil, err
	}
	ring, err := s.ensureSendRing()
	if err != nil {
		return true, err
	}
	return true, ring.trySend(parts[0])
}

func (s *BoundSocket) ensureSendRing() (*sendRing, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	if s.sendRing != nil {
		return s.sendRing, nil
	}
	ring, err := newSendRing(s.handle, s.ringSize)
	if err != nil {
		return nil, err
	}
	s.sendRing = ring
	return ring, nil
}

func (s *BoundSocket) ensureRecvRing() (*recvRing, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	if s.recvRing != nil {
		return s.recvRing, nil
	}
	ring, err := newRecvRing(s.handle, s.ringSize)
	if err != nil {
		return nil, err
	}
	s.recvRing = ring
	return ring, nil
}

func (s *BoundSocket) close() error {
	s.closed.Store(true)
	defer func() {
		s.handle = nil
	}()
	// NOTE: This drops messages the ring read ahead that fn didn't take; see
	// Socket.Run.
	if s.recvRing != nil {
		s.recvRing.close()
		s.recvRing = nil
	}
	if s.sendRing == nil {
		return nil
	}
	// Run returns without waiting for a peer. The worker hands the last
	// messages to the socket meanwhile, and later sends wait behind them.
	s.sendRing.finish()
	s.state.pendingSendRing = s.sendRing
	s.sendRing = nil
	return nil
}
