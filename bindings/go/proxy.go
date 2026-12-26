package omq

import (
	"bytes"
	"context"
	"errors"
	"sync"
)

// ProxyOptions configures Proxy.
type ProxyOptions struct {
	// Capture receives best-effort copies of forwarded messages.
	Capture *Socket
	// Control receives PAUSE, RESUME, TERMINATE, and KILL commands.
	Control *Socket
	// BurstSize has no effect: neither side waits for the other's messages.
	BurstSize int
}

// Proxy forwards messages between frontend and backend, in both directions at
// the same time. When it returns, a message that it has received and could not
// forward yet goes back to its socket.
func Proxy(ctx context.Context, frontend, backend *Socket, opts ProxyOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if frontend == nil || backend == nil {
		return &ConfigError{Err: "proxy sockets must not be nil"}
	}
	var flows []*proxyFlow
	if frontend.socketType.canRecv() && backend.socketType.canSend() {
		flows = append(flows, &proxyFlow{source: frontend, target: backend, capture: opts.Capture})
	}
	if frontend != backend && backend.socketType.canRecv() && frontend.socketType.canSend() {
		flows = append(flows, &proxyFlow{source: backend, target: frontend, capture: opts.Capture})
	}
	if len(flows) == 0 {
		return &ConfigError{Err: "proxy sockets cannot forward in either direction"}
	}
	defer func() {
		for _, flow := range flows {
			flow.release()
		}
	}()

	paused := false
	for {
		active := flows
		if paused {
			active = nil
		}
		command, err := proxyUntilCommand(ctx, active, opts.Control)
		if err != nil {
			return err
		}
		done, err := proxyApplyControl(ctx, opts.Control, command, &paused)
		if done || err != nil {
			return err
		}
	}
}

// proxyUntilCommand runs flows until control receives a command, ctx ends, or a
// flow fails. None of them runs any more when it returns.
func proxyUntilCommand(ctx context.Context, flows []*proxyFlow, control *Socket) (command Message, err error) {
	phase, stop := context.WithCancel(ctx)
	var running sync.WaitGroup
	defer running.Wait()
	defer stop()

	failed := make(chan error, len(flows))
	for _, flow := range flows {
		running.Go(func() {
			failed <- flow.run(phase)
			stop()
		})
	}
	if control == nil {
		return Message{}, <-failed
	}
	command, err = control.Recv(phase)
	if err != nil && ctx.Err() == nil {
		// A flow may have ended the phase.
		select {
		case err = <-failed:
		default:
		}
	}
	return command, err
}

// proxyFlow is one direction of a proxy.
type proxyFlow struct {
	source, target, capture *Socket
	// held is a received message that target has not taken yet.
	held    Message
	holding bool
}

func (f *proxyFlow) run(ctx context.Context) error {
	for {
		if !f.holding {
			msg, err := f.source.Recv(ctx)
			if err != nil {
				return err
			}
			f.held, f.holding = msg, true
		}
		err := f.target.Send(ctx, f.held)
		if err != nil && (ctx.Err() != nil || errors.Is(err, ErrClosed)) {
			return err
		}
		f.holding = false
		if err != nil {
			return err
		}
		if f.capture != nil {
			_ = f.capture.TrySend(f.held)
		}
	}
}

func (f *proxyFlow) release() {
	if f.holding {
		f.source.putBack(f.held)
	}
}

func proxyApplyControl(ctx context.Context, control *Socket, msg Message, paused *bool) (bool, error) {
	command := msg.Bytes()
	switch {
	case bytes.Equal(command, []byte("PAUSE")):
		*paused = true
	case bytes.Equal(command, []byte("RESUME")):
		*paused = false
	case bytes.Equal(command, []byte("TERMINATE")), bytes.Equal(command, []byte("KILL")):
		return true, nil
	}
	if control.socketType == Rep {
		if err := control.Send(ctx, Bytes(nil)); err != nil {
			return false, err
		}
	}
	return false, nil
}
