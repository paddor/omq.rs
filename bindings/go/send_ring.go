package omq

import (
	"context"
	"runtime"
	"sync/atomic"
	"unsafe"
)

const (
	defaultSendRingDescCapacity    = 4096
	defaultSendRingPayloadCapacity = 16 * 1024 * 1024

	sendRingControlHead         = 0
	sendRingControlTail         = 128
	sendRingControlClosed       = 256
	sendRingControlWorkerParked = 384
	sendRingControlWakeEpoch    = 512
	sendRingControlSubmitted    = 768

	sendRingSpinLimit = 512
	// This many checks take about as long as parking once.
	sendRingSubmitSpins = 8192
)

type sendRingDesc struct {
	payload    uint64
	payloadLen uint64
	payloadEnd uint64
	_          [5]uint64
}

type sendRing struct {
	handle        *nativeSendRing
	control       unsafe.Pointer
	descriptors   []sendRingDesc
	payload       []byte
	descMask      uint64
	payloadMask   uint64
	tail          uint64
	cachedHead    uint64
	reclaimedHead uint64
	payloadTail   uint64
	payloadHead   uint64
	// closing ends when the socket closes.
	closing context.Context
}

func newSendRing(socket *nativeSocket, ringSize int) (*sendRing, error) {
	descCapacity := defaultSendRingDescCapacity
	if ringSize > 0 {
		descCapacity = ringSize
	}
	handle, memory, err := sendRingCreateNative(
		socket,
		descCapacity,
		defaultSendRingPayloadCapacity,
	)
	if err != nil {
		return nil, err
	}
	if memory.control == nil || memory.descriptors == nil || memory.payload == nil ||
		memory.descCapacity <= 0 || memory.payloadCapacity <= 0 ||
		!isPowerOfTwo(uint64(memory.descCapacity)) ||
		!isPowerOfTwo(uint64(memory.payloadCapacity)) {
		sendRingCloseNative(handle)
		return nil, &ConfigError{Err: "native send ring returned invalid memory"}
	}
	return &sendRing{
		handle:      handle,
		control:     memory.control,
		descriptors: unsafe.Slice((*sendRingDesc)(memory.descriptors), memory.descCapacity),
		payload:     unsafe.Slice((*byte)(memory.payload), memory.payloadCapacity),
		descMask:    uint64(memory.descCapacity - 1),
		payloadMask: uint64(memory.payloadCapacity - 1),
	}, nil
}

// fitsSendRing reports whether a message with these parts goes through the send
// ring. Other messages go to the socket directly.
func fitsSendRing(parts [][]byte) bool {
	return len(parts) == 1 && len(parts[0]) < defaultSendRingPayloadCapacity
}

func (r *sendRing) trySend(body []byte) error {
	if r.closedAcquire() {
		return r.error()
	}
	if r.descIsFull() {
		return ErrAgain
	}
	reservation, ok := r.reservePayload(len(body))
	if !ok {
		r.reclaimConsumed()
		reservation, ok = r.reservePayload(len(body))
		if !ok {
			return ErrAgain
		}
	}

	if len(body) > 0 {
		copy(r.payload[reservation.offset:reservation.offset+uint64(len(body))], body)
	}
	desc := &r.descriptors[r.tail&r.descMask]
	desc.payload = reservation.offset
	desc.payloadLen = uint64(len(body))
	desc.payloadEnd = reservation.end
	r.tail++
	atomic.StoreUint64(r.tailPtr(), r.tail)
	// Pairs with the worker's parked-flag store and tail recheck.
	if atomic.LoadUint64(r.workerParkedPtr()) != 0 &&
		atomic.CompareAndSwapUint64(r.workerParkedPtr(), 1, 0) {
		sendRingWakeNative(r.handle)
	}
	runtime.KeepAlive(body)
	return nil
}

// trySubmitted returns nil once the socket has taken every message sent through
// the ring, so that a message sent directly can't overtake them, and ErrAgain
// before that. An awake worker is done within the few microseconds this spins.
func (r *sendRing) trySubmitted() error {
	for range sendRingSpinLimit {
		if r.submittedAcquire() == r.tail {
			return nil
		}
	}
	if r.closedAcquire() {
		return r.error()
	}
	return ErrAgain
}

// waitSpace parks until the ring head moves past seenHead, the ring or the
// socket closes, or ctx ends.
func (r *sendRing) waitSpace(ctx context.Context, seenHead uint64) error {
	epoch := atomic.LoadUint64(r.wakeEpochPtr())
	if r.headAcquire() != seenHead || r.closedAcquire() {
		return nil
	}
	return r.park(ctx, func() { sendRingWaitNative(r.handle, seenHead, epoch, -1) })
}

// waitSubmitted waits until the socket has taken every message sent through the
// ring, the ring or the socket closes, or ctx ends. It spins before it parks. It doesn't
// yield: the goroutine is locked to its thread, so that is slower than
// parking.
func (r *sendRing) waitSubmitted(ctx context.Context) error {
	for range sendRingSubmitSpins {
		if r.submittedAcquire() == r.tail {
			return nil
		}
	}
	epoch := atomic.LoadUint64(r.wakeEpochPtr())
	if r.submittedAcquire() == r.tail || r.closedAcquire() {
		return nil
	}
	return r.park(ctx, func() { sendRingWaitSubmittedNative(r.handle, r.tail, epoch, -1) })
}

// park calls wait and makes it return when ctx ends or the socket closes.
func (r *sendRing) park(ctx context.Context, wait func()) error {
	wake := func() { sendRingWakeNative(r.handle) }
	defer whenDone(ctx, wake)()
	defer whenDone(r.closing, wake)()
	if err := errFromContext(ctx); err != nil {
		return err
	}
	if r.closing.Err() != nil {
		return ErrClosed
	}
	wait()
	return errFromContext(ctx)
}

// finish makes the worker hand every queued message to the socket and then
// exit. It doesn't wait; see waitFinished.
func (r *sendRing) finish() {
	sendRingFinishNative(r.handle)
}

// finished reports whether the worker of a finishing ring has exited.
func (r *sendRing) finished() bool {
	return r.closedAcquire()
}

// waitFinished waits until the worker of a finishing ring has exited or ctx
// ends.
func (r *sendRing) waitFinished(ctx context.Context) error {
	defer whenDone(ctx, func() { sendRingWakeNative(r.handle) })()
	for {
		// Read the epoch before the checks: a wake that comes after a check
		// ends the wait below.
		epoch := atomic.LoadUint64(r.wakeEpochPtr())
		if r.finished() {
			return nil
		}
		if err := errFromContext(ctx); err != nil {
			return err
		}
		sendRingWaitNative(r.handle, r.headAcquire(), epoch, -1)
	}
}

// free stops the worker, dropping the messages it still holds, and frees the
// ring. It returns the error that stopped the worker early, if any.
func (r *sendRing) free() error {
	if r == nil || r.handle == nil {
		return nil
	}
	err := sendRingErrorNative(r.handle)
	sendRingCloseNative(r.handle)
	r.handle = nil
	r.control = nil
	r.descriptors = nil
	r.payload = nil
	return err
}

// runSendRing is the send ring of a Run.
type runSendRing struct {
	*sendRing
	// stopped ends when the socket gives up the messages left in the ring.
	stopped context.Context
	stop    context.CancelFunc
	// done is closed when the socket has every message of the Run, and the ring
	// is freed. err is then what stopped the worker early, if anything.
	done chan struct{}
	err  error
}

func newRunSendRing(ring *sendRing) *runSendRing {
	stopped, stop := context.WithCancel(context.Background())
	return &runSendRing{sendRing: ring, stopped: stopped, stop: stop, done: make(chan struct{})}
}

// finish ends the ring in the background. The Run doesn't use it any more.
func (r *runSendRing) finish() {
	r.sendRing.finish()
	go func() {
		defer close(r.done)
		defer r.stop()
		_ = r.waitFinished(r.stopped)
		r.err = r.free()
	}()
}

func (r *sendRing) descIsFull() bool {
	if r.tail-r.cachedHead < uint64(len(r.descriptors)) {
		return false
	}
	r.cachedHead = r.headAcquire()
	return r.tail-r.cachedHead >= uint64(len(r.descriptors))
}

func (r *sendRing) reservePayload(length int) (sendRingReservation, bool) {
	if length == 0 {
		return sendRingReservation{offset: 0, end: r.payloadTail}, true
	}
	cursor := r.payloadTail
	offset := cursor & r.payloadMask
	needed := uint64(length)
	if offset+uint64(length) > uint64(len(r.payload)) {
		pad := uint64(len(r.payload)) - offset
		cursor += pad
		needed += pad
		offset = 0
	}
	if cursor+uint64(length)-r.payloadHead > uint64(len(r.payload)) {
		return sendRingReservation{}, false
	}
	r.payloadTail += needed
	return sendRingReservation{offset: offset, end: cursor + uint64(length)}, true
}

func (r *sendRing) reclaimConsumed() {
	head := r.headAcquire()
	for r.reclaimedHead != head {
		desc := r.descriptors[r.reclaimedHead&r.descMask]
		r.payloadHead = desc.payloadEnd
		r.reclaimedHead++
	}
	r.cachedHead = head
	if head == r.tail {
		// The ring is empty. Start over at offset 0, so that a body fits that
		// is larger than the space before and after the current offset.
		r.payloadTail = 0
		r.payloadHead = 0
	}
}

func (r *sendRing) headAcquire() uint64 {
	return atomic.LoadUint64(r.headPtr())
}

func (r *sendRing) submittedAcquire() uint64 {
	return atomic.LoadUint64(r.submittedPtr())
}

func (r *sendRing) closedAcquire() bool {
	return atomic.LoadUint64(r.closedPtr()) != 0
}

func (r *sendRing) error() error {
	if err := sendRingErrorNative(r.handle); err != nil {
		return err
	}
	return ErrClosed
}

func (r *sendRing) headPtr() *uint64 {
	return (*uint64)(unsafe.Add(r.control, sendRingControlHead))
}

func (r *sendRing) tailPtr() *uint64 {
	return (*uint64)(unsafe.Add(r.control, sendRingControlTail))
}

func (r *sendRing) workerParkedPtr() *uint64 {
	return (*uint64)(unsafe.Add(r.control, sendRingControlWorkerParked))
}

func (r *sendRing) wakeEpochPtr() *uint64 {
	return (*uint64)(unsafe.Add(r.control, sendRingControlWakeEpoch))
}

func (r *sendRing) submittedPtr() *uint64 {
	return (*uint64)(unsafe.Add(r.control, sendRingControlSubmitted))
}

func (r *sendRing) closedPtr() *uint64 {
	return (*uint64)(unsafe.Add(r.control, sendRingControlClosed))
}

type sendRingReservation struct {
	offset uint64
	end    uint64
}

func isPowerOfTwo(value uint64) bool {
	return value > 0 && value&(value-1) == 0
}
