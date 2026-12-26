package omq

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestInprocPushPull(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	endpoint := "inproc://go-push-pull"
	bound, err := pull.Bind(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}

	sendCtx, cancelSend := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelSend()
	if err := push.Send(sendCtx, String("hello")); err != nil {
		t.Fatal(err)
	}

	msg, err := pull.RecvTimeout(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := msg.String(); got != "hello" {
		t.Fatalf("message = %q, want hello", got)
	}
}

func TestMultipart(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	bound, err := pull.Bind("inproc://go-multipart")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}

	want := Multipart([]byte("a"), []byte("b"), []byte("c"))
	if err := push.SendTimeout(want, 2*time.Second); err != nil {
		t.Fatal(err)
	}

	got, err := pull.RecvTimeout(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	parts := got.Parts()
	if len(parts) != 3 || string(parts[0]) != "a" || string(parts[1]) != "b" || string(parts[2]) != "c" {
		t.Fatalf("parts = %#v", parts)
	}
}

func TestTimeoutsAndTry(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	if _, err := pull.Bind("inproc://go-timeouts"); err != nil {
		t.Fatal(err)
	}

	if _, err := pull.TryRecv(); !errors.Is(err, ErrAgain) {
		t.Fatalf("TryRecv err = %v, want ErrAgain", err)
	}
	if _, err := pull.RecvTimeout(5 * time.Millisecond); !errors.Is(err, ErrTimeout) {
		t.Fatalf("RecvTimeout err = %v, want ErrTimeout", err)
	}
}

func TestRunRecvInto(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	bound, err := pull.Bind("inproc://go-run-recv-into")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- push.Run(runCtx, func(socket *BoundSocket) error {
			return socket.SendBlocking(Bytes([]byte("ring")))
		})
	}()

	err = pull.Run(runCtx, func(socket *BoundSocket) error {
		buf := make([]byte, 16)
		n, err := socket.RecvIntoBlocking(buf)
		if err != nil {
			return err
		}
		if got := string(buf[:n]); got != "ring" {
			t.Fatalf("message = %q, want ring", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
}

func TestRunKeepsQueuedSendsAfterReturning(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)

	endpoint, err := push.Bind("inproc://go-run-queued-send")
	if err != nil {
		t.Fatal(err)
	}
	// The send ring takes the message while the PUSH has no peer yet.
	err = push.Run(context.Background(), func(socket *BoundSocket) error {
		return socket.SendBlocking(String("queued"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := pull.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	msg, err := pull.RecvTimeout(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := msg.String(); got != "queued" {
		t.Fatalf("message = %q, want queued", got)
	}
}

func TestSendAfterRunWaitsBehindQueuedSends(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)

	endpoint, err := push.Bind("inproc://go-run-queued-send-order")
	if err != nil {
		t.Fatal(err)
	}
	const queued = 100
	err = push.Run(context.Background(), func(socket *BoundSocket) error {
		for i := 0; i < queued; i++ {
			if err := socket.SendBlocking(String(fmt.Sprintf("run-%d", i))); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sendErr := make(chan error, 1)
	go func() {
		sendErr <- push.SendTimeout(String("after"), 5*time.Second)
	}()
	if err := pull.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	if err := <-sendErr; err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= queued; i++ {
		want := "after"
		if i < queued {
			want = fmt.Sprintf("run-%d", i)
		}
		msg, err := pull.RecvTimeout(time.Second)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if got := msg.String(); got != want {
			t.Fatalf("message %d = %q, want %q", i, got, want)
		}
	}
}

func TestCloseLingersOnQueuedRunSends(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)

	endpoint, err := push.Bind("inproc://go-run-queued-send-linger")
	if err != nil {
		t.Fatal(err)
	}
	err = push.Run(context.Background(), func(socket *BoundSocket) error {
		return socket.SendBlocking(String("lingered"))
	})
	if err != nil {
		t.Fatal(err)
	}
	closeErr := make(chan error, 1)
	go func() {
		closeErr <- push.CloseLinger(context.Background(), 5*time.Second)
	}()
	if err := pull.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	if err := <-closeErr; err != nil {
		t.Fatal(err)
	}
	msg, err := pull.RecvTimeout(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := msg.String(); got != "lingered" {
		t.Fatalf("message = %q, want lingered", got)
	}
}

func TestRunTryRecvIntoReleasesSendRingSlot(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	bound, err := pull.Bind("inproc://go-run-try-recv-into")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- push.Run(runCtx, func(socket *BoundSocket) error {
			return socket.SendBlocking(Bytes([]byte("view")))
		})
	}()

	err = pull.Run(runCtx, func(socket *BoundSocket) error {
		buf := make([]byte, 16)
		for {
			n, err := socket.TryRecvInto(buf)
			if err == nil {
				if got := string(buf[:n]); got != "view" {
					t.Fatalf("message = %q, want view", got)
				}
				return nil
			}
			if !errors.Is(err, ErrAgain) {
				return err
			}
			if err := runCtx.Err(); err != nil {
				return err
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
}

func TestChannels(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	bound, err := pull.Bind("inproc://go-channels")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pullCh, err := pull.Channels(runCtx, ChannelOptions{Capacity: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer pullCh.Close()
	pushCh, err := push.Channels(runCtx, ChannelOptions{Capacity: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer pushCh.Close()

	if pullCh.Tx != nil {
		t.Fatal("PULL Tx is not nil")
	}
	if pushCh.Rx != nil {
		t.Fatal("PUSH Rx is not nil")
	}

	select {
	case pushCh.Tx <- String("via-channel"):
	case <-runCtx.Done():
		t.Fatal(runCtx.Err())
	}

	select {
	case msg := <-pullCh.Rx:
		if got := msg.String(); got != "via-channel" {
			t.Fatalf("message = %q, want via-channel", got)
		}
	case err := <-pullCh.Errors:
		t.Fatal(err)
	case <-runCtx.Done():
		t.Fatal(runCtx.Err())
	}
}

func TestMonitorListening(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	monitor, err := pull.Monitor()
	if err != nil {
		t.Fatal(err)
	}
	defer monitor.Close()

	if _, err := pull.Bind("inproc://go-monitor"); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		event, err := monitor.Recv(runCtx)
		if err != nil {
			t.Fatal(err)
		}
		if event.Kind == "LISTENING" {
			return
		}
	}
}

func TestSocketTypeCreation(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	types := []SocketType{
		Pair, Pub, Sub, Req, Rep, Dealer, Router, Pull, Push, XPub,
		XSub, Stream, Server, Client, Radio, Dish, Gather, Scatter, Peer, Channel,
	}
	for _, socketType := range types {
		socket := newTestSocket(t, ctx, socketType)
		closeSocket(t, socket)
	}
}

func TestLZ4TCP(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	bound, err := pull.Bind("lz4+tcp://127.0.0.1:*")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}
	if err := push.SendTimeout(String("compressed"), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	msg, err := pull.RecvTimeout(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := msg.String(); got != "compressed" {
		t.Fatalf("message = %q, want compressed", got)
	}
}

func openTestContext(t *testing.T) *Context {
	t.Helper()
	ctx, err := Open(Config{IOThreads: 2})
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

func newTestSocket(t *testing.T, ctx *Context, socketType SocketType, options ...SocketOption) *Socket {
	t.Helper()
	socket, err := ctx.Socket(socketType, options...)
	if err != nil {
		t.Fatal(err)
	}
	return socket
}

func closeSocket(t *testing.T, socket *Socket) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := socket.Close(ctx); err != nil && !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func closeContext(t *testing.T, ctx *Context) {
	t.Helper()
	closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := ctx.CloseContext(closeCtx); err != nil && !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}
