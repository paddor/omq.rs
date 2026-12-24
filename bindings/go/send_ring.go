package omq

import (
	"context"
	"runtime"
	"sync/atomic"
	"time"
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

	sendRingSpinLimit = 512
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

func (r *sendRing) trySend(body []byte) (bool, error) {
	if r == nil || r.handle == nil {
		return false, nil
	}
	if len(body) >= len(r.payload) {
		if ok, err := r.drain(-1); err != nil || !ok {
			return true, err
		}
		return false, nil
	}
	if r.closedAcquire() {
		return true, r.error()
	}
	if r.descIsFull() {
		return true, ErrAgain
	}
	reservation, ok := r.reservePayload(len(body))
	if !ok {
		r.reclaimConsumed()
		reservation, ok = r.reservePayload(len(body))
		if !ok {
			return true, ErrAgain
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
	return true, nil
}

// waitSpace parks until the ring head moves past seenHead, the ring closes,
// or ctx ends.
func (r *sendRing) waitSpace(ctx context.Context, seenHead uint64) error {
	epoch := atomic.LoadUint64(r.wakeEpochPtr())
	if r.headAcquire() != seenHead || r.closedAcquire() {
		return nil
	}
	woken := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		sendRingWakeNative(r.handle)
		close(woken)
	})
	if errFromContext(ctx) == nil {
		sendRingWaitNative(r.handle, seenHead, epoch, -1)
	}
	if !stop() {
		<-woken
	}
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
	woken := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		sendRingWakeNative(r.handle)
		close(woken)
	})
	for {
		// Read the epoch before the checks: a wake that comes after a check
		// ends the wait below.
		epoch := atomic.LoadUint64(r.wakeEpochPtr())
		if r.finished() || errFromContext(ctx) != nil {
			break
		}
		sendRingWaitNative(r.handle, r.headAcquire(), epoch, -1)
	}
	if !stop() {
		<-woken
	}
	if r.finished() {
		return nil
	}
	return errFromContext(ctx)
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

func (r *sendRing) drain(timeoutMillis int64) (bool, error) {
	if r == nil || r.handle == nil {
		return true, nil
	}
	start := time.Now()
	timeout := saturatedNanos(timeoutMillis)
	spins := 0
	for {
		epoch := atomic.LoadUint64(r.wakeEpochPtr())
		head := r.headAcquire()
		if r.tail == head {
			break
		}
		if r.closedAcquire() {
			return false, r.error()
		}
		if timeoutMillis == 0 {
			return false, nil
		}
		remaining := int64(-1)
		if timeoutMillis > 0 {
			elapsed := time.Since(start)
			if elapsed >= timeout {
				return false, nil
			}
			remaining = max(1, (timeout - elapsed).Milliseconds())
		}
		if spins < sendRingSpinLimit {
			runtime.Gosched()
			spins++
			continue
		}
		sendRingWaitNative(r.handle, head, epoch, remaining)
	}
	r.reclaimConsumed()
	return true, nil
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

func (r *sendRing) closedPtr() *uint64 {
	return (*uint64)(unsafe.Add(r.control, sendRingControlClosed))
}

type sendRingReservation struct {
	offset uint64
	end    uint64
}

func saturatedNanos(timeoutMillis int64) time.Duration {
	if timeoutMillis <= 0 {
		return time.Duration(timeoutMillis)
	}
	maxMillis := int64(1<<63-1) / int64(time.Millisecond)
	if timeoutMillis >= maxMillis {
		return time.Duration(1<<63 - 1)
	}
	return time.Duration(timeoutMillis) * time.Millisecond
}

func isPowerOfTwo(value uint64) bool {
	return value > 0 && value&(value-1) == 0
}
