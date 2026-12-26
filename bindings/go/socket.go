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
	// handleMu is held for reading while a call uses handle. Close takes it for
	// writing, which waits for the end of those calls.
	handleMu  sync.RWMutex
	handle    *nativeSocket
	owner     *contextState
	closed    atomic.Bool
	closeOnce sync.Once
	closeDone chan struct{}
	closeErr  error
	// linger is the configured one in nanoseconds, negative for forever.
	linger atomic.Int64
	// closing ends when Close starts, and with it the waits for a lane.
	closing     context.Context
	stopClosing context.CancelFunc
	// cancels are the handles of calls that wait in native code. Close fires
	// them.
	cancelsMu sync.Mutex
	cancels   map[*nativeCancel]struct{}
	// recvCancel is that of the receive in recvLane, if it waits.
	recvCancel *nativeCancel
	authMu     sync.Mutex
	authIDs    []uint64

	runLane lane
	// recvLane and sendLane are held by the receive and the send that wait in
	// native code. sendLane is nil for types where each message can wait for a
	// peer of its own.
	recvLane lane
	sendLane lane
	// sendMu guards runSendRing, the send ring of a Run. Other sends wait until
	// the socket has its last message, so that they don't overtake any.
	sendMu      sync.Mutex
	runSendRing *runSendRing
}

// lane lets in one call at a time. The others wait for it without a thread of
// their own.
type lane chan struct{}

func (l lane) tryEnter() bool {
	if l == nil {
		return true
	}
	select {
	case l <- struct{}{}:
		return true
	default:
		return false
	}
}

func (l lane) leave() {
	if l != nil {
		<-l
	}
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
		closeDone:   make(chan struct{}),
		closing:     closing,
		stopClosing: stopClosing,
		cancels:     make(map[*nativeCancel]struct{}),
		runLane:     make(lane, 1),
		recvLane:    make(lane, 1),
	}
	switch socketType {
	case Router, Server, Peer, Stream:
	default:
		state.sendLane = make(lane, 1)
	}
	socket := &Socket{
		state:      state,
		socketType: socketType,
		owner:      owner,
		ringSize:   ringSize,
		overrun:    overrun,
	}
	socket.cleanup = runtime.AddCleanup(socket, cleanupSocketState, state)
	return socket
}

// callSocket returns the result of a native call on s.
func callSocket[T any](s *Socket, fn func(*nativeSocket) (T, error)) (result T, err error) {
	state := s.stateOrNil()
	if state == nil {
		return result, ErrClosed
	}
	err = state.withHandle(func(handle *nativeSocket) error {
		result, err = fn(handle)
		return err
	})
	keepAlive(s)
	return result, err
}

func doSocket(s *Socket, fn func(*nativeSocket) error) error {
	state := s.stateOrNil()
	if state == nil {
		return ErrClosed
	}
	err := state.withHandle(fn)
	keepAlive(s)
	return err
}

// use returns the native handle, which then stays valid until done. Calls that
// use it can run at the same time.
func (s *socketState) use() (*nativeSocket, error) {
	// Only Close locks handleMu for writing, so a failure is final.
	if !s.handleMu.TryRLock() {
		return nil, ErrClosed
	}
	if s.closed.Load() || s.handle == nil {
		s.done()
		return nil, ErrClosed
	}
	return s.handle, nil
}

func (s *socketState) done() {
	s.handleMu.RUnlock()
}

// withHandle calls fn with the native handle.
func (s *socketState) withHandle(fn func(*nativeSocket) error) error {
	handle, err := s.use()
	if err != nil {
		return err
	}
	defer s.done()
	return fn(handle)
}

// enter waits until l is free, ctx ends, or the socket closes.
func (s *socketState) enter(ctx context.Context, l lane) error {
	if l.tryEnter() {
		return nil
	}
	select {
	case l <- struct{}{}:
		return nil
	case <-ctx.Done():
		return errFromContext(ctx)
	case <-s.closing.Done():
		return ErrClosed
	}
}

// cancelable calls wait with a cancel handle that fires when ctx ends or one of
// the sockets closes. What wait has done counts, also if that happens meanwhile.
func cancelable(ctx context.Context, wait func(*nativeCancel) error, sockets ...*socketState) error {
	cancel := cancelNewNative()
	if cancel == nil {
		return &Error{Err: "cancellation allocation failed"}
	}
	defer cancelFreeNative(cancel)
	for _, socket := range sockets {
		socket.addCancel(cancel)
		defer socket.removeCancel(cancel)
	}
	defer whenDone(ctx, func() { cancelNative(cancel) })()

	err := wait(cancel)
	if errors.Is(err, ErrCanceled) {
		if ctxErr := errFromContext(ctx); ctxErr != nil {
			return ctxErr
		}
		for _, socket := range sockets {
			if socket.closed.Load() {
				return ErrClosed
			}
		}
	}
	return err
}

// whenDone calls fire when ctx ends. After the returned function, fire has
// returned or is never called.
func whenDone(ctx context.Context, fire func()) (stop func()) {
	fired := make(chan struct{})
	stopAfter := context.AfterFunc(ctx, func() {
		fire()
		close(fired)
	})
	return func() {
		if !stopAfter() {
			<-fired
		}
	}
}

// addCancel lets Close fire cancel until removeCancel.
func (s *socketState) addCancel(cancel *nativeCancel) {
	s.cancelsMu.Lock()
	defer s.cancelsMu.Unlock()
	s.cancels[cancel] = struct{}{}
	if s.closed.Load() {
		cancelNative(cancel)
	}
}

func (s *socketState) removeCancel(cancel *nativeCancel) {
	s.cancelsMu.Lock()
	defer s.cancelsMu.Unlock()
	delete(s.cancels, cancel)
}

func (s *socketState) cancelAll() {
	s.cancelsMu.Lock()
	defer s.cancelsMu.Unlock()
	for cancel := range s.cancels {
		cancelNative(cancel)
	}
}

// settleSendRing returns ErrAgain while other sends have to wait for a Run. The
// caller holds sendMu.
func (s *socketState) settleSendRing() error {
	ring := s.runSendRing
	if ring == nil {
		return nil
	}
	select {
	case <-ring.done:
		s.runSendRing = nil
		return ring.err
	default:
		return ErrAgain
	}
}

// waitSendRing waits as long as settleSendRing returns ErrAgain.
func (s *socketState) waitSendRing(ctx context.Context) error {
	for {
		s.sendMu.Lock()
		ring := s.runSendRing
		err := s.settleSendRing()
		s.sendMu.Unlock()
		if !errors.Is(err, ErrAgain) {
			return err
		}
		select {
		case <-ring.done:
		case <-ctx.Done():
			return errFromContext(ctx)
		case <-s.closing.Done():
			return ErrClosed
		}
	}
}

// closeSendRing gives the send ring a Run left behind until linger ends to
// hand its last messages to the socket, then drops the rest. A negative
// linger waits forever.
func (s *socketState) closeSendRing(linger time.Duration) {
	s.sendMu.Lock()
	ring := s.runSendRing
	s.runSendRing = nil
	s.sendMu.Unlock()
	if ring == nil {
		return
	}
	if linger >= 0 {
		defer time.AfterFunc(linger, ring.stop).Stop()
	}
	<-ring.done
}

// Bind binds this socket to an endpoint and returns the bound endpoint.
func (s *Socket) Bind(endpoint string) (string, error) {
	return s.BindContext(context.Background(), endpoint)
}

// BindContext binds this socket to an endpoint and returns the bound endpoint.
func (s *Socket) BindContext(ctx context.Context, endpoint string) (string, error) {
	timeout, err := endpointTimeout(ctx)
	if err != nil {
		return "", err
	}
	return callSocket(s, func(handle *nativeSocket) (string, error) {
		if timeout < 0 {
			return socketBindNative(handle, endpoint)
		}
		return socketBindTimeoutNative(handle, endpoint, timeout)
	})
}

// Connect connects this socket to an endpoint.
func (s *Socket) Connect(endpoint string) error {
	return s.ConnectContext(context.Background(), endpoint)
}

// ConnectContext connects this socket to an endpoint.
func (s *Socket) ConnectContext(ctx context.Context, endpoint string) error {
	timeout, err := endpointTimeout(ctx)
	if err != nil {
		return err
	}
	return doSocket(s, func(handle *nativeSocket) error {
		if timeout < 0 {
			return socketConnectNative(handle, endpoint)
		}
		return socketConnectTimeoutNative(handle, endpoint, timeout)
	})
}

// Unbind removes a previously bound endpoint.
func (s *Socket) Unbind(endpoint string) error {
	return doSocket(s, func(handle *nativeSocket) error {
		return socketUnbindNative(handle, endpoint)
	})
}

// Disconnect removes a previously connected endpoint.
func (s *Socket) Disconnect(endpoint string) error {
	return doSocket(s, func(handle *nativeSocket) error {
		return socketDisconnectNative(handle, endpoint)
	})
}

// Send sends a message, waiting until ctx is done or the socket accepts it.
func (s *Socket) Send(ctx context.Context, msg Message) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := errFromContext(ctx); err != nil {
		return err
	}
	err := s.TrySend(msg)
	if !errors.Is(err, ErrAgain) {
		return err
	}
	err = s.state.sendWait(ctx, msg)
	keepAlive(s)
	return err
}

// TrySend sends a message without waiting for queue capacity.
func (s *Socket) TrySend(msg Message) error {
	_, err := s.trySend(func(handle *nativeSocket) (int, error) {
		return 1, socketMessageSendNative(handle, msg)
	})
	return err
}

func (s *Socket) trySendBatch(messages []Message) (int, error) {
	return s.trySend(func(handle *nativeSocket) (int, error) {
		return socketMessagesTrySendNative(handle, messages)
	})
}

func (s *Socket) trySend(send func(*nativeSocket) (int, error)) (int, error) {
	return callSocket(s, func(handle *nativeSocket) (int, error) {
		s.state.sendMu.Lock()
		defer s.state.sendMu.Unlock()
		if err := s.state.settleSendRing(); err != nil {
			return 0, err
		}
		return send(handle)
	})
}

// sendWait sends msg once the socket has space.
func (s *socketState) sendWait(ctx context.Context, msg Message) error {
	if err := s.enter(ctx, s.sendLane); err != nil {
		return err
	}
	defer s.sendLane.leave()
	if err := s.waitSendRing(ctx); err != nil {
		return err
	}
	return s.withHandle(func(handle *nativeSocket) error {
		return cancelable(ctx, func(cancel *nativeCancel) error {
			return socketMessageSendCancelableNative(handle, cancel, msg)
		}, s)
	})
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
	msg, err := s.TryRecv()
	if !errors.Is(err, ErrAgain) {
		return msg, err
	}
	err = s.state.recvWait(ctx, func(handle *nativeSocket, cancel *nativeCancel) error {
		msg, err = socketMessageRecvCancelableNative(handle, cancel)
		return err
	})
	keepAlive(s)
	return msg, err
}

// RecvInto receives a single-part message into dst.
func (s *Socket) RecvInto(ctx context.Context, dst []byte) (int, error) {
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
	err = s.state.recvWait(ctx, func(handle *nativeSocket, cancel *nativeCancel) error {
		n, err = socketMessageRecvIntoCancelableNative(handle, cancel, dst)
		return err
	})
	keepAlive(s)
	return n, err
}

// TryRecv receives one message without waiting.
func (s *Socket) TryRecv() (Message, error) {
	return callSocket(s, socketMessageRecvNative)
}

// TryRecvInto receives one single-part message into dst without waiting.
func (s *Socket) TryRecvInto(dst []byte) (int, error) {
	return callSocket(s, func(handle *nativeSocket) (int, error) {
		return socketMessageRecvIntoNative(handle, dst)
	})
}

// recvWait calls recv, which waits for a message.
func (s *socketState) recvWait(ctx context.Context, recv func(*nativeSocket, *nativeCancel) error) error {
	if err := s.enter(ctx, s.recvLane); err != nil {
		return err
	}
	defer s.recvLane.leave()
	return s.withHandle(func(handle *nativeSocket) error {
		for {
			err := cancelable(ctx, func(cancel *nativeCancel) error {
				s.setRecvCancel(cancel)
				defer s.setRecvCancel(nil)
				return recv(handle, cancel)
			}, s)
			// After restartRecv, ctx and the socket are still there.
			if !errors.Is(err, ErrCanceled) || ctx.Err() != nil {
				return err
			}
		}
	})
}

// putBack returns a received message, so that the next receive gets it.
func (s *Socket) putBack(msg Message) {
	_ = doSocket(s, func(handle *nativeSocket) error {
		return socketMessagePutBackNative(handle, msg)
	})
	s.state.restartRecv()
}

func (s *socketState) setRecvCancel(cancel *nativeCancel) {
	s.cancelsMu.Lock()
	defer s.cancelsMu.Unlock()
	s.recvCancel = cancel
}

// restartRecv makes a waiting receive look at the socket again. It doesn't
// notice messages that are put back.
func (s *socketState) restartRecv() {
	s.cancelsMu.Lock()
	defer s.cancelsMu.Unlock()
	if s.recvCancel != nil {
		cancelNative(s.recvCancel)
	}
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
	return doSocket(s, func(handle *nativeSocket) error {
		return socketSubscribeNative(handle, prefix)
	})
}

// SubscribeString adds a SUB prefix from a string.
func (s *Socket) SubscribeString(prefix string) error {
	return s.Subscribe([]byte(prefix))
}

// Unsubscribe removes a SUB prefix.
func (s *Socket) Unsubscribe(prefix []byte) error {
	return doSocket(s, func(handle *nativeSocket) error {
		return socketUnsubscribeNative(handle, prefix)
	})
}

// UnsubscribeString removes a SUB prefix from a string.
func (s *Socket) UnsubscribeString(prefix string) error {
	return s.Unsubscribe([]byte(prefix))
}

// Join adds a DISH group.
func (s *Socket) Join(group []byte) error {
	return doSocket(s, func(handle *nativeSocket) error {
		return socketJoinNative(handle, group)
	})
}

// JoinString adds a DISH group from a string.
func (s *Socket) JoinString(group string) error {
	return s.Join([]byte(group))
}

// Leave removes a DISH group.
func (s *Socket) Leave(group []byte) error {
	return doSocket(s, func(handle *nativeSocket) error {
		return socketLeaveNative(handle, group)
	})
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
		count, err := s.waitConnectedOnce(minPeers)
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
		return s.waitConnectedOnce(minPeers)
	}
	if timeout < 0 {
		return s.WaitConnected(context.Background(), minPeers)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.WaitConnected(ctx, minPeers)
}

func (s *Socket) waitConnectedOnce(minPeers int) (int, error) {
	return callSocket(s, func(handle *nativeSocket) (int, error) {
		return socketWaitConnectedNative(handle, minPeers, 0)
	})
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
		count, err := s.waitSubscribedOnce(minSubscriptions)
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
		return s.waitSubscribedOnce(minSubscriptions)
	}
	if timeout < 0 {
		return s.WaitSubscribed(context.Background(), minSubscriptions)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return s.WaitSubscribed(ctx, minSubscriptions)
}

func (s *Socket) waitSubscribedOnce(minSubscriptions uint64) (uint64, error) {
	return callSocket(s, func(handle *nativeSocket) (uint64, error) {
		return socketWaitSubscribedNative(handle, minSubscriptions, 0)
	})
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
	err := state.close(ctx, state.configuredLinger())
	s.cleanup.Stop()
	keepAlive(s)
	return err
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
	err := state.close(ctx, linger)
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

// Run calls fn with a BoundSocket, for one long-running hot loop per socket. It
// is not meant for a call per message. A Run waits for the end of an earlier
// one. The calling goroutine stays on its OS thread until fn returns.
//
// Other calls on this socket can run meanwhile. BoundSocket receives read ahead
// up to 512 messages, which other receives don't see until Run returns. After a
// BoundSocket send on PUSH or SCATTER, other sends wait until Run returns.
//
// Messages that fn has not read or sent by then are kept: later receives get
// them, and queued sends still go out.
//
// Close ends BoundSocket calls with ErrClosed and waits for fn to return, so fn
// must not call it.
func (s *Socket) Run(ctx context.Context, fn func(*BoundSocket) error) error {
	if fn == nil {
		return &ConfigError{Err: "nil socket run function"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s.stateOrNil() == nil {
		return ErrClosed
	}
	err := s.run(ctx, fn)
	keepAlive(s)
	return err
}

func (s *Socket) run(ctx context.Context, fn func(*BoundSocket) error) (err error) {
	state := s.state
	if err := state.enter(ctx, state.runLane); err != nil {
		return err
	}
	// Close enters the lane before it frees the handle.
	defer state.runLane.leave()
	if state.closed.Load() {
		return ErrClosed
	}
	if err := errFromContext(ctx); err != nil {
		return err
	}

	// Native code wakes the thread that registered the cancel handle.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	cancel := cancelNewNative()
	if cancel == nil {
		return &Error{Err: "run cancellation allocation failed"}
	}
	defer cancelFreeNative(cancel)
	cancelRegisterCurrentNative(cancel)
	state.addCancel(cancel)
	defer state.removeCancel(cancel)
	defer whenDone(ctx, func() { cancelNative(cancel) })()

	bound := &BoundSocket{
		state:      state,
		handle:     state.handle,
		socketType: s.socketType,
		ringSize:   s.ringSize,
		ctx:        ctx,
		cancel:     cancel,
	}
	defer bound.close()
	return fn(bound)
}

func cleanupSocketState(state *socketState) {
	if state == nil {
		return
	}
	state.startClose(state.configuredLinger())
}

func (s *socketState) configuredLinger() time.Duration {
	return time.Duration(s.linger.Load())
}

// close waits for the end of startClose as long as ctx allows.
func (s *socketState) close(ctx context.Context, linger time.Duration) error {
	s.startClose(linger)
	return s.waitClose(ctx)
}

// startClose ends all waiting calls and closes the socket in the background. A
// negative linger waits forever.
func (s *socketState) startClose(linger time.Duration) {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		s.stopClosing()
		s.cancelAll()
		go s.finishClose(linger)
	})
}

func (s *socketState) finishClose(linger time.Duration) {
	defer close(s.closeDone)
	s.runLane <- struct{}{}
	s.handleMu.Lock()
	handle := s.handle
	s.handle = nil
	s.handleMu.Unlock()

	started := time.Now()
	s.closeSendRing(linger)
	if linger >= 0 {
		linger = max(0, linger-time.Since(started))
	}
	s.closeErr = socketCloseNative(handle, linger)
	socketFreeNative(handle)
	s.releaseAuthCallbacks()
	if s.owner != nil {
		s.owner.removeSocket(s)
	}
}

func (s *socketState) waitClose(ctx context.Context) error {
	select {
	case <-s.closeDone:
		return s.closeErr
	case <-ctx.Done():
		return errFromContext(ctx)
	}
}

// endpointTimeout returns the time left for a bind or connect in milliseconds,
// or -1 for one without a deadline.
func endpointTimeout(ctx context.Context) (int64, error) {
	if ctx == nil {
		return -1, nil
	}
	if err := errFromContext(ctx); err != nil {
		return 0, err
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return -1, nil
	}
	return max(1, time.Until(deadline).Milliseconds()), nil
}

func (s *Socket) stateOrNil() *socketState {
	if s == nil {
		return nil
	}
	return s.state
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
	defer s.optionsMu.Unlock()
	record(&s.options)
	linger := s.options.Linger.Value
	if s.options.LingerNever {
		linger = -1
	}
	s.state.linger.Store(int64(linger))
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
	// settled is set once the messages of an earlier Run are out of the way.
	settled  bool
	sendRing *sendRing
	recvRing *recvRing
}

// Context returns the Run context.
func (s *BoundSocket) Context() context.Context {
	if s == nil || s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

// Send sends a message, waiting until ctx is done or the socket accepts it.
func (s *BoundSocket) Send(ctx context.Context, msg Message) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if !s.settled {
		if err := s.state.waitSendRing(ctx); err != nil {
			return err
		}
		s.settled = true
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
				return cancelable(ctx, func(cancel *nativeCancel) error {
					return socketMessageSendCancelableNative(s.handle, cancel, msg)
				}, s.state)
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

// TrySend sends a message without waiting for queue capacity.
func (s *BoundSocket) TrySend(msg Message) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if !s.settled {
		s.state.sendMu.Lock()
		err := s.state.settleSendRing()
		s.state.sendMu.Unlock()
		if err != nil {
			return err
		}
		s.settled = true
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
	err = cancelable(ctx, func(cancel *nativeCancel) error {
		cancelRegisterCurrentNative(cancel)
		for {
			n, err = ring.recvIntoCancelable(dst, cancel)
			if !errors.Is(err, ErrAgain) {
				return err
			}
		}
	}, s.state)
	return n, err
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
	for {
		if err := errFromContext(ctx); err != nil {
			return 0, err
		}
		ring, err := s.ensureRecvRing()
		if err != nil {
			return 0, err
		}
		// ErrCanceled means that ctx has ended or the socket closes.
		n, err := ring.recvIntoCancelable(dst, s.cancel)
		if !errors.Is(err, ErrAgain) && !errors.Is(err, ErrCanceled) {
			return n, err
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
	if s == nil || s.handle == nil || s.closed.Load() || s.state.closed.Load() {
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
	ring.closing = s.state.closing
	s.sendRing = ring
	s.state.sendMu.Lock()
	defer s.state.sendMu.Unlock()
	s.state.runSendRing = newRunSendRing(ring)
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

func (s *BoundSocket) close() {
	s.closed.Store(true)
	s.handle = nil
	// The socket keeps the messages that fn has not read.
	if s.recvRing != nil {
		s.recvRing.close()
		s.recvRing = nil
		s.state.restartRecv()
	}
	if s.sendRing != nil {
		// Run returns without waiting for a peer. The worker hands the last
		// messages to the socket meanwhile, and later sends wait behind them.
		s.state.runSendRing.finish()
		s.sendRing = nil
	}
}
