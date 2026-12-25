package omq

import (
	"context"
	"errors"
	"math/rand/v2"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestReqRepScalarCallsCanMoveBetweenThreads(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	rep := newTestSocket(t, ctx, Rep)
	defer closeSocket(t, rep)
	req := newTestSocket(t, ctx, Req)
	defer closeSocket(t, req)

	endpoint, err := rep.Bind("inproc://go-req-rep-thread-migration")
	if err != nil {
		t.Fatal(err)
	}
	if err := req.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	sent := make(chan error, 1)
	releaseThread := make(chan struct{})
	defer close(releaseThread)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		sent <- req.SendTimeout(String("question"), time.Second)
		<-releaseThread
	}()
	if err := <-sent; err != nil {
		t.Fatal(err)
	}

	query, err := rep.RecvTimeout(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := query.String(); got != "question" {
		t.Fatalf("query = %q, want question", got)
	}
	if err := rep.SendTimeout(String("answer"), time.Second); err != nil {
		t.Fatal(err)
	}
	reply, err := req.RecvTimeout(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := reply.String(); got != "answer" {
		t.Fatalf("reply = %q, want answer", got)
	}
}

func TestReqScalarReceiveCancellationAndClose(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	rep := newTestSocket(t, ctx, Rep)
	defer closeSocket(t, rep)
	req := newTestSocket(t, ctx, Req)
	defer closeSocket(t, req)

	endpoint, err := rep.Bind("inproc://go-req-recv-cancel-close")
	if err != nil {
		t.Fatal(err)
	}
	if err := req.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := req.SendTimeout(String("question"), time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := req.RecvTimeout(5 * time.Millisecond); !errors.Is(err, ErrTimeout) {
		t.Fatalf("RecvTimeout err = %v, want ErrTimeout", err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, err := req.Recv(context.Background())
		errCh <- err
	}()
	time.Sleep(time.Millisecond)
	if err := req.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Recv err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("receive did not unblock after close")
	}
}

// A call that the owner has started returns its result, not the end of the
// context: a receive may have taken a message, and a send handed one over.
func TestCanceledCallReportsWhatItDid(t *testing.T) {
	for name, kind := range map[string]socketOpKind{
		"Recv":         socketOpRecvWait,
		"RecvInto":     socketOpRecvIntoWait,
		"Send":         socketOpSend,
		"waiting Send": socketOpSendWait,
	} {
		t.Run(name, func(t *testing.T) {
			testCanceledCallReportsWhatItDid(t, kind)
		})
	}
}

func testCanceledCallReportsWhatItDid(t *testing.T, kind socketOpKind) {
	state := &socketState{
		ops:       make(chan socketOp),
		ownerDone: make(chan struct{}),
	}
	accepted := make(chan socketOp)
	release := make(chan struct{})
	go func() {
		op := <-state.ops
		op.call.started.Store(true)
		accepted <- op
		<-release
		op.call.resp <- socketResult{message: String("welcome")}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan socketResult, 1)
	go func() {
		result, err := state.do(ctx, false, socketOp{kind: kind})
		result.err = err
		done <- result
	}()

	<-accepted
	cancel()
	select {
	case result := <-done:
		close(release)
		t.Fatalf("call returned before its result: %v", result.err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)

	select {
	case result := <-done:
		if result.err != nil {
			t.Fatal(result.err)
		}
		if got := result.message.String(); got != "welcome" {
			t.Fatalf("message = %q, want welcome", got)
		}
	case <-time.After(time.Second):
		t.Fatal("call did not return its result")
	}
}

func TestTimeoutsLoseAndSendNothing(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	push := newTestSocket(t, ctx, Push, SendHWM(4))
	defer closeSocket(t, push)
	pull := newTestSocket(t, ctx, Pull, RecvHWM(4))
	defer closeSocket(t, pull)
	endpoint, err := pull.Bind("inproc://go-timeouts")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	accepted := make(chan []string, 1)
	go func() {
		var sent []string
		for i := range 10_000 {
			body := strconv.Itoa(i)
			err := push.SendTimeout(String(body), time.Duration(1+rand.IntN(40))*time.Microsecond)
			if err == nil {
				sent = append(sent, body)
			} else if !errors.Is(err, ErrTimeout) {
				t.Errorf("Send err = %v, want ErrTimeout", err)
			}
		}
		accepted <- sent
	}()

	var sent, received []string
	start := time.Now()
	for (sent == nil || len(received) < len(sent)) && time.Since(start) < 30*time.Second {
		msg, err := pull.RecvTimeout(time.Duration(1+rand.IntN(40)) * time.Microsecond)
		if err == nil {
			received = append(received, msg.String())
			continue
		}
		if !errors.Is(err, ErrTimeout) {
			t.Fatalf("Recv err = %v, want ErrTimeout", err)
		}
		select {
		case sent = <-accepted:
		default:
		}
	}
	if msg, err := pull.RecvTimeout(50 * time.Millisecond); err == nil {
		received = append(received, msg.String())
	}
	if !slices.Equal(received, sent) {
		t.Fatalf("received %d messages, want the %d accepted ones", len(received), len(sent))
	}
}

func TestConcurrentSendReceive(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	endpoint, err := pull.Bind("inproc://go-concurrent-send-recv")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	const goroutines = 4
	const perGoroutine = 64
	var wg sync.WaitGroup
	for worker := 0; worker < goroutines; worker++ {
		wg.Go(func() {
			for i := 0; i < perGoroutine; i++ {
				sendCtx, cancel := context.WithTimeout(context.Background(), time.Second)
				err := push.Send(sendCtx, String("msg"))
				cancel()
				if err != nil {
					t.Errorf("worker %d send %d: %v", worker, i, err)
					return
				}
			}
		})
	}

	for i := 0; i < goroutines*perGoroutine; i++ {
		msg, err := pull.RecvTimeout(time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if got := msg.String(); got != "msg" {
			t.Fatalf("message = %q, want msg", got)
		}
	}
	wg.Wait()
}

func TestConcurrentCloseAndReceive(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	if _, err := pull.Bind("inproc://go-close-recv-race"); err != nil {
		t.Fatal(err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, err := pull.Recv(context.Background())
		errCh <- err
	}()
	time.Sleep(time.Millisecond)
	if err := pull.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Recv err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("receive did not unblock after close")
	}
}

func TestCloseDuringReceiveDoesNotTouchFreedCancel(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	for i := 0; i < 500; i++ {
		pull := newTestSocket(t, ctx, Pull)
		errCh := make(chan error, 1)
		go func() {
			_, err := pull.Recv(context.Background())
			errCh <- err
		}()
		runtime.Gosched()

		if err := pull.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := <-errCh; !errors.Is(err, ErrClosed) {
			t.Fatalf("Recv err = %v, want ErrClosed", err)
		}
	}
}
