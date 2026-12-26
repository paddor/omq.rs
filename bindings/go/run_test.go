package omq

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunBlockingReceiveHonorsContext(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	if _, err := pull.Bind("inproc://go-run-cancel"); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	err := pull.Run(runCtx, func(socket *BoundSocket) error {
		buf := make([]byte, 16)
		_, err := socket.RecvIntoBlocking(buf)
		return err
	})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("Run err = %v, want ErrTimeout", err)
	}
}

func TestBoundRecvIntoUsesContextAndRing(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	bound, err := pull.Bind("inproc://go-bound-recv-context")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}
	if err := push.SendTimeout(String("ring-context"), time.Second); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err = pull.Run(runCtx, func(socket *BoundSocket) error {
		buf := make([]byte, 32)
		n, err := socket.RecvInto(runCtx, buf)
		if err != nil {
			return err
		}
		if got := string(buf[:n]); got != "ring-context" {
			t.Fatalf("message = %q, want ring-context", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestBoundRecvIntoTimeoutReceivesMessage(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	bound, err := pull.Bind("inproc://go-bound-recv-timeout")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}
	if err := push.SendTimeout(String("timeout-message"), time.Second); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err = pull.Run(runCtx, func(socket *BoundSocket) error {
		buf := make([]byte, 32)
		n, err := socket.RecvIntoTimeout(buf, time.Second)
		if err != nil {
			return err
		}
		if got := string(buf[:n]); got != "timeout-message" {
			t.Fatalf("message = %q, want timeout-message", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestBoundRecvIntoTimeoutSemantics(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	if _, err := pull.Bind("inproc://go-bound-recv-timeout-empty"); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := pull.Run(runCtx, func(socket *BoundSocket) error {
		buf := make([]byte, 8)
		if _, err := socket.RecvIntoTimeout(buf, 0); !errors.Is(err, ErrAgain) {
			t.Fatalf("RecvIntoTimeout(0) err = %v, want ErrAgain", err)
		}
		if _, err := socket.RecvIntoTimeout(buf, time.Millisecond); !errors.Is(err, ErrTimeout) {
			t.Fatalf("RecvIntoTimeout(positive) err = %v, want ErrTimeout", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestBoundRecvIntoTimeoutNegativeUsesRunContext(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	if _, err := pull.Bind("inproc://go-bound-recv-negative-timeout"); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	err := pull.Run(runCtx, func(socket *BoundSocket) error {
		buf := make([]byte, 8)
		_, err := socket.RecvIntoTimeout(buf, -1)
		return err
	})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("Run err = %v, want ErrTimeout", err)
	}
}

func TestCloseContextReturnsWhileRunCallbackIsActive(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)

	started := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_ = pull.Run(context.Background(), func(socket *BoundSocket) error {
			close(started)
			<-release
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Run did not start")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := pull.Close(closeCtx); !errors.Is(err, ErrTimeout) {
		t.Fatalf("Close err = %v, want ErrTimeout", err)
	}
	close(release)

	done := make(chan error, 1)
	go func() {
		done <- pull.Close(context.Background())
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("socket close did not finish")
	}
}

// After a send of a Run, other sends wait so that they don't overtake it.
func TestSendThatWaitedForRunSendsNothingAfterItsContext(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	endpoint, err := pull.Bind("inproc://go-run-canceled-send")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	err = push.Run(context.Background(), func(bound *BoundSocket) error {
		if err := bound.TrySend(String("first")); err != nil {
			return err
		}
		if err := push.TrySend(String("early")); !errors.Is(err, ErrAgain) {
			t.Errorf("TrySend err = %v, want ErrAgain", err)
		}
		if err := push.SendTimeout(String("late"), 5*time.Millisecond); !errors.Is(err, ErrTimeout) {
			t.Errorf("SendTimeout err = %v, want ErrTimeout", err)
		}
		return bound.TrySend(String("second"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := push.SendTimeout(String("last"), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"first", "second", "last"} {
		assertRecvString(t, pull, want)
	}
}

func TestBoundSocketRejectsUseAfterRun(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)

	var boundPush *BoundSocket
	if err := push.Run(context.Background(), func(socket *BoundSocket) error {
		boundPush = socket
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := boundPush.TrySend(String("late")); !errors.Is(err, ErrClosed) {
		t.Fatalf("TrySend err = %v, want ErrClosed", err)
	}
	if err := boundPush.SendBlocking(String("late")); !errors.Is(err, ErrClosed) {
		t.Fatalf("SendBlocking err = %v, want ErrClosed", err)
	}

	var boundPull *BoundSocket
	if err := pull.Run(context.Background(), func(socket *BoundSocket) error {
		boundPull = socket
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	if _, err := boundPull.TryRecvInto(buf); !errors.Is(err, ErrClosed) {
		t.Fatalf("TryRecvInto err = %v, want ErrClosed", err)
	}
}

func TestRunSendRingCloseDoesNotHangWithoutPeer(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	done := make(chan error, 1)
	go func() {
		done <- push.Run(context.Background(), func(socket *BoundSocket) error {
			return socket.SendBlocking(String("queued"))
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not return after send ring close")
	}
}

func TestRunReusesSendRingForLargeBodiesOfAnySize(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	endpoint, err := pull.Bind("inproc://go-run-large-bodies")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	const mib = 1 << 20
	err = push.Run(context.Background(), func(socket *BoundSocket) error {
		for i, size := range []int{9 * mib, 12 * mib, 1000, 16*mib - 1, 10 * mib} {
			body := make([]byte, size)
			body[0], body[size-1] = byte(i), byte(i+100)
			sendCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := socket.Send(sendCtx, Bytes(body))
			cancel()
			if err != nil {
				return fmt.Errorf("send of %d bytes: %w", size, err)
			}
			message, err := pull.RecvTimeout(5 * time.Second)
			if err != nil {
				return fmt.Errorf("receive of %d bytes: %w", size, err)
			}
			if got := message.Parts()[0]; !bytes.Equal(got, body) {
				return fmt.Errorf("body %d of %d bytes arrived changed", i, size)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRunKeepsOrderOfSinglePartAndMultipartSends(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	endpoint, err := pull.Bind("tcp://127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	const count = 2000
	sent := make(chan error, 1)
	go func() {
		sent <- push.Run(context.Background(), func(socket *BoundSocket) error {
			for i := range count {
				message := String(fmt.Sprint(i))
				if i%2 == 1 {
					message = NewMessage(message.Bytes(), []byte("tail"))
				}
				if err := socket.SendBlocking(message); err != nil {
					return err
				}
			}
			return nil
		})
	}()
	for i := range count {
		message, err := pull.RecvTimeout(5 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(message.Parts()[0]), fmt.Sprint(i); got != want {
			t.Fatalf("message %s arrived in place of message %s", got, want)
		}
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
}

func TestRunDirectSendStaysBehindMessageOfMutedRing(t *testing.T) {
	multipart := NewMessage([]byte("second"), []byte("tail"))
	large := Bytes(make([]byte, defaultSendRingPayloadCapacity))
	for name, send := range map[string]func(*BoundSocket) error{
		"multipart": func(socket *BoundSocket) error {
			err := socket.TrySend(multipart)
			for errors.Is(err, ErrAgain) && socket.Context().Err() == nil {
				runtime.Gosched()
				err = socket.TrySend(multipart)
			}
			return err
		},
		"large": func(socket *BoundSocket) error { return socket.SendBlocking(large) },
	} {
		t.Run(name, func(t *testing.T) {
			for round := range 20 {
				first := sendPastMutedRing(t, fmt.Sprintf("inproc://go-run-%s-%d", name, round), send)
				if got := first.String(); got != "first" {
					t.Fatalf("round %d: a message of %d bytes overtook the first one", round, len(got))
				}
			}
		})
	}
}

// sendPastMutedRing lets the ring worker wait for a peer with one message in
// its hands, calls send, and returns the message that a new peer receives
// first.
func sendPastMutedRing(t *testing.T, endpoint string, send func(*BoundSocket) error) Message {
	t.Helper()
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	if _, err := push.Bind(endpoint); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	taken := make(chan struct{})
	sent := make(chan error, 1)
	go func() {
		sent <- push.Run(runCtx, func(socket *BoundSocket) error {
			if err := socket.TrySend(String("first")); err != nil {
				return err
			}
			for socket.sendRing.headAcquire() != socket.sendRing.tail {
				runtime.Gosched()
			}
			close(taken)
			return send(socket)
		})
	}()
	<-taken
	if err := pull.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	first, err := pull.RecvTimeout(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	return first
}

func TestRunDirectSendNeedsNoReceiverForEarlierMessage(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	endpoint, err := pull.Bind("inproc://go-run-direct-needs-no-receiver")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	// The first body keeps its ring slot until it is received.
	messages := []Message{
		Bytes(make([]byte, 1000)),
		NewMessage([]byte("a"), []byte("b")),
		Bytes(make([]byte, defaultSendRingPayloadCapacity)),
	}
	err = push.Run(context.Background(), func(socket *BoundSocket) error {
		for i, message := range messages {
			sendCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := socket.Send(sendCtx, message)
			cancel()
			if err != nil {
				return fmt.Errorf("send of message %d: %w", i, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, message := range messages {
		got, err := pull.RecvTimeout(5 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if got.Len() != message.Len() || len(got.Parts()[0]) != len(message.Parts()[0]) {
			t.Fatalf("message %d arrived with %d parts", i, got.Len())
		}
	}
}

func TestRunRecvIntoTakesMessagesLargerThanItsRing(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	endpoint, err := pull.Bind("inproc://go-run-large-recv")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	// The ring holds 4 MiB: two of 3 MiB don't fit at once, one of 5 MiB never.
	sizes := []int{3 << 20, 3 << 20, 0, 5 << 20, 10}
	for i, size := range sizes {
		if err := push.SendTimeout(Bytes(bytes.Repeat([]byte{byte(i)}, size)), time.Second); err != nil {
			t.Fatal(err)
		}
	}
	err = pull.Run(context.Background(), func(bound *BoundSocket) error {
		buf := make([]byte, 5<<20)
		for i, size := range sizes {
			n, err := bound.RecvIntoTimeout(buf, 5*time.Second)
			if err != nil {
				return fmt.Errorf("message %d: %w", i, err)
			}
			if n != size || bytes.Count(buf[:n], []byte{byte(i)}) != n {
				return fmt.Errorf("message %d has %d bytes, want %d of %d", i, n, size, i)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Recv and Run read messages ahead. Neither may keep them from the other.
func TestRunAndRecvShareTheirReadAhead(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	endpoint, err := pull.Bind("inproc://go-run-read-ahead")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	const rounds = 100
	for i := range 2 * rounds {
		if err := push.SendTimeout(String(fmt.Sprint(i)), time.Second); err != nil {
			t.Fatal(err)
		}
	}

	next := 0
	check := func(body string) error {
		if body != fmt.Sprint(next) {
			return fmt.Errorf("received %q, want %d", body, next)
		}
		next++
		return nil
	}
	for range rounds {
		msg, err := pull.RecvTimeout(5 * time.Second)
		if err != nil {
			t.Fatalf("Recv after %d messages: %v", next, err)
		}
		if err := check(msg.String()); err != nil {
			t.Fatal(err)
		}
		err = pull.Run(context.Background(), func(bound *BoundSocket) error {
			buf := make([]byte, 16)
			n, err := bound.RecvIntoTimeout(buf, 5*time.Second)
			if err != nil {
				return fmt.Errorf("receive after %d messages: %w", next, err)
			}
			return check(string(buf[:n]))
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestRunLeavesUnreadMessagesToWaitingReceiveAny(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	endpoint, err := pull.Bind("inproc://go-run-unread")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	unread := Multipart([]byte("three"), nil, []byte("parts"))
	for _, msg := range []Message{String("read"), unread, String("last")} {
		if err := push.SendTimeout(msg, time.Second); err != nil {
			t.Fatal(err)
		}
	}

	received := make(chan Message, 1)
	err = pull.Run(context.Background(), func(bound *BoundSocket) error {
		if _, err := bound.RecvIntoTimeout(make([]byte, 16), 5*time.Second); err != nil {
			return err
		}
		go func() {
			event, err := ReceiveAnyTimeout(5*time.Second, pull)
			if err != nil {
				t.Error("ReceiveAny:", err)
			}
			received <- event.Message
		}()
		// It waits by then. The test passes too if it does not.
		time.Sleep(20 * time.Millisecond)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if msg := <-received; !msg.Equal(unread) {
		t.Fatalf("ReceiveAny got %q, want %q", msg.Parts(), unread.Parts())
	}
	assertRecvString(t, pull, "last")
}

func TestRunReturnsOnlyAfterItsFunction(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)

	runCtx, cancel := context.WithCancel(context.Background())
	var ended atomic.Bool
	err := pull.Run(runCtx, func(*BoundSocket) error {
		cancel()
		time.Sleep(50 * time.Millisecond)
		ended.Store(true)
		return nil
	})
	if !ended.Load() {
		t.Fatalf("Run returned %v while its function ran", err)
	}
	if err != nil {
		t.Fatalf("Run err = %v, want that of its function", err)
	}
}

func TestCloseEndsWaitingRun(t *testing.T) {
	recvInto := func(bound *BoundSocket) error {
		_, err := bound.RecvInto(context.Background(), make([]byte, 16))
		return err
	}
	recvIntoBlocking := func(bound *BoundSocket) error {
		_, err := bound.RecvIntoBlocking(make([]byte, 16))
		return err
	}
	sendUntilFull := func(bound *BoundSocket) error {
		for {
			if err := bound.SendBlocking(String("queued")); err != nil {
				return err
			}
		}
	}
	sendMultipart := func(bound *BoundSocket) error {
		return bound.SendBlocking(Multipart([]byte("two"), []byte("parts")))
	}
	for _, test := range []struct {
		name       string
		socketType SocketType
		run        func(*BoundSocket) error
	}{
		{"RecvInto", Pull, recvInto},
		{"RecvIntoBlocking", Pull, recvIntoBlocking},
		{"Send with a full ring", Push, sendUntilFull},
		{"Send past the ring", Push, sendMultipart},
		{"Send without a ring", Dealer, sendMultipart},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := openTestContext(t)
			socket := newTestSocket(t, ctx, test.socketType)
			waiting := waitingCall(func() error { return socket.Run(context.Background(), test.run) })
			if err := finishes(t, "Close", func() error { return socket.Close(context.Background()) }); err != nil {
				t.Fatal(err)
			}
			err := finishes(t, "Run", func() error { return <-waiting })
			if !errors.Is(err, ErrClosed) {
				t.Fatalf("Run err = %v, want ErrClosed", err)
			}
			closeContext(t, ctx)
		})
	}
}
