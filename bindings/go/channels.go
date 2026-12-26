package omq

import (
	"context"
	"errors"
	"sync"
)

// ChannelOptions configures Socket.Channels.
type ChannelOptions struct {
	// Capacity sets Go channel capacity.
	Capacity int
	// OverrunPolicy controls receive channel overrun behavior.
	OverrunPolicy OverrunPolicy
}

// SocketChannels exposes a socket through Go channels.
type SocketChannels struct {
	// Rx receives socket messages when the socket can receive.
	Rx <-chan Message
	// Tx sends socket messages when the socket can send.
	Tx chan<- Message
	// Events receives monitor events when monitoring is available.
	Events <-chan MonitorEvent
	// Errors receives worker errors.
	Errors <-chan error

	cancel context.CancelFunc
	done   chan struct{}
}

// Channels adapts a socket to Go channels until ctx ends or the socket closes.
// Then Rx and Errors are closed, and nothing takes messages from Tx any more. A
// message from Tx that can't be sent is dropped and its error goes to Errors.
func (s *Socket) Channels(ctx context.Context, opts ChannelOptions) (*SocketChannels, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	policy := opts.OverrunPolicy
	if policy == OverrunBlock {
		policy = s.overrun
	}
	capacity := opts.Capacity
	if capacity <= 0 {
		capacity = 1024
	}
	ctx, cancel := context.WithCancel(ctx)
	errorsCh := make(chan error, capacity)
	eventsCh := make(chan MonitorEvent, capacity)
	done := make(chan struct{})
	var wg sync.WaitGroup

	var rx chan Message
	var tx chan Message

	monitor, monitorErr := s.Monitor()

	if s.socketType.canRecv() {
		rx = make(chan Message, capacity)
		wg.Go(func() {
			defer close(rx)
			for {
				msg, err := s.Recv(ctx)
				if err != nil {
					if !errors.Is(err, ErrCanceled) && !errors.Is(err, ErrClosed) {
						reportError(errorsCh, err)
					}
					return
				}
				ok, err := sendRx(ctx, rx, msg, policy)
				if err != nil {
					reportError(errorsCh, err)
				}
				if !ok {
					s.putBack(msg)
					return
				}
			}
		})
	}

	if s.socketType.canSend() {
		tx = make(chan Message, capacity)
		wg.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-s.state.closing.Done():
					return
				case msg, ok := <-tx:
					if !ok || !sendChannelBatch(ctx, s, tx, msg, errorsCh) {
						return
					}
				}
			}
		})
	}

	if monitorErr == nil {
		wg.Go(func() {
			defer monitor.Close()
			defer close(eventsCh)
			for {
				event, err := monitor.Recv(ctx)
				if err != nil {
					if !errors.Is(err, ErrCanceled) && !errors.Is(err, ErrClosed) {
						reportError(errorsCh, err)
					}
					return
				}
				select {
				case eventsCh <- event:
				case <-ctx.Done():
					return
				case <-s.state.closing.Done():
					return
				}
			}
		})
	} else {
		close(eventsCh)
	}

	go func() {
		wg.Wait()
		close(errorsCh)
		close(done)
	}()

	return &SocketChannels{
		Rx:     rx,
		Tx:     tx,
		Events: eventsCh,
		Errors: errorsCh,
		cancel: cancel,
		done:   done,
	}, nil
}

// Close stops channel workers. Messages in Rx stay readable. A received
// message that found Rx full goes back to the socket. Messages in Tx that the
// socket has not taken yet are dropped.
func (c *SocketChannels) Close() {
	if c == nil {
		return
	}
	c.cancel()
	<-c.done
}

func reportError(errorsCh chan<- error, err error) {
	select {
	case errorsCh <- err:
	default:
	}
}

// sendRx hands msg to rx. It returns false once the worker has to end, and rx
// has not got msg then.
func sendRx(ctx context.Context, rx chan Message, msg Message, policy OverrunPolicy) (bool, error) {
	switch policy {
	case OverrunDropNewest:
		select {
		case rx <- msg:
		default:
		}
		return true, nil
	case OverrunDropOldest:
		select {
		case rx <- msg:
			return true, nil
		default:
		}
		select {
		case <-rx:
		default:
		}
		// There is room now: only this worker sends to rx.
		rx <- msg
		return true, nil
	case OverrunReturnError:
		select {
		case rx <- msg:
			return true, nil
		default:
			return false, &Error{Err: "receive channel overrun"}
		}
	default:
		// With room in rx, the end of ctx must not drop the message.
		select {
		case rx <- msg:
			return true, nil
		default:
		}
		select {
		case rx <- msg:
			return true, nil
		case <-ctx.Done():
			return false, nil
		}
	}
}

// sendChannelBatch sends first and messages that wait in tx. It returns false
// once ctx has ended or the socket is closed.
func sendChannelBatch(ctx context.Context, socket *Socket, tx <-chan Message, first Message, errorsCh chan<- error) bool {
	if errFromContext(ctx) != nil {
		return false
	}
	batch := make([]Message, 0, 64)
	batch = append(batch, first)
drain:
	for len(batch) < cap(batch) {
		if errFromContext(ctx) != nil {
			return false
		}
		select {
		case msg, ok := <-tx:
			if !ok {
				break drain
			}
			batch = append(batch, msg)
		default:
			break drain
		}
	}

	for len(batch) > 0 {
		sent, err := socket.trySendBatch(batch)
		batch = batch[sent:]
		if errors.Is(err, ErrAgain) {
			err = socket.Send(ctx, batch[0])
			if err == nil {
				batch = batch[1:]
			}
		}
		if err == nil {
			continue
		}
		if errors.Is(err, ErrCanceled) || errors.Is(err, ErrClosed) {
			return false
		}
		reportError(errorsCh, err)
		if errFromContext(ctx) != nil {
			return false
		}
		batch = batch[1:]
	}
	return true
}
