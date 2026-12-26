package omq

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"
)

func TestOpenRejectsInvalidConfig(t *testing.T) {
	if _, err := Open(Config{IOThreads: -1}); err == nil {
		t.Fatal("Open with negative IOThreads succeeded")
	}
	if _, err := Open(Config{RingSize: -1}); err == nil {
		t.Fatal("Open with negative RingSize succeeded")
	}
}

func TestNativeStatsTrackContextAndSocket(t *testing.T) {
	baseline := nativeStatsNative()
	ctx, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	afterOpen := nativeStatsNative()
	if afterOpen.contextsCreated != baseline.contextsCreated+1 {
		t.Fatalf("contextsCreated = %d, want %d", afterOpen.contextsCreated, baseline.contextsCreated+1)
	}
	if afterOpen.contextsLive != baseline.contextsLive+1 {
		t.Fatalf("contextsLive = %d, want %d", afterOpen.contextsLive, baseline.contextsLive+1)
	}

	socket, err := ctx.Socket(Pull, Linger(0))
	if err != nil {
		_ = ctx.Close()
		t.Fatal(err)
	}
	afterSocket := nativeStatsNative()
	if afterSocket.socketsCreated != baseline.socketsCreated+1 {
		t.Fatalf("socketsCreated = %d, want %d", afterSocket.socketsCreated, baseline.socketsCreated+1)
	}
	if afterSocket.socketsLive != baseline.socketsLive+1 {
		t.Fatalf("socketsLive = %d, want %d", afterSocket.socketsLive, baseline.socketsLive+1)
	}

	if err := socket.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := ctx.Close(); err != nil {
		t.Fatal(err)
	}
	final := nativeStatsNative()
	if leak := final.liveGrowthSince(baseline); leak != "" {
		t.Fatalf("native live growth after close: %s", leak)
	}
}

func TestContextCloseClosesOwnedSockets(t *testing.T) {
	ctx := openTestContext(t)
	pull := newTestSocket(t, ctx, Pull)

	closeContext(t, ctx)

	if _, err := pull.TryRecv(); !errors.Is(err, ErrClosed) {
		t.Fatalf("TryRecv err = %v, want ErrClosed", err)
	}
	if _, err := ctx.Socket(Push); !errors.Is(err, ErrClosed) {
		t.Fatalf("Socket after close err = %v, want ErrClosed", err)
	}
}

func TestSharedContextCloseDoesNotTerminateOwner(t *testing.T) {
	owner := openTestContext(t)
	defer closeContext(t, owner)

	key, err := owner.ShareKey()
	if err != nil {
		t.Fatal(err)
	}
	shared, err := OpenShared(key)
	if err != nil {
		t.Fatal(err)
	}
	closeContext(t, shared)

	socket := newTestSocket(t, owner, Pull)
	defer closeSocket(t, socket)
}

func TestOwnerCloseKeepsSharedContextAlive(t *testing.T) {
	owner := openTestContext(t)
	key, err := owner.ShareKey()
	if err != nil {
		t.Fatal(err)
	}
	shared, err := OpenShared(key)
	if err != nil {
		t.Fatal(err)
	}
	pull := newTestSocket(t, shared, Pull)
	push := newTestSocket(t, shared, Push)
	endpoint, err := pull.Bind("inproc://go-owner-close")
	if err != nil {
		t.Fatal(err)
	}
	waiting := waitingCall(func() error {
		event, err := ReceiveAnyTimeout(10*time.Second, pull)
		if err == nil && event.Message.String() != "message" {
			err = errors.New("received " + event.Message.String())
		}
		return err
	})
	closeContext(t, owner)

	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := push.SendTimeout(String("message"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := finishes(t, "ReceiveAny", func() error { return <-waiting }); err != nil {
		t.Fatal(err)
	}
	third, err := OpenShared(key)
	if err != nil {
		t.Fatal(err)
	}
	closeContext(t, third)
	closeContext(t, shared)
	if _, err := OpenShared(key); !errors.Is(err, ErrClosed) {
		t.Fatalf("OpenShared after the last close: err = %v, want ErrClosed", err)
	}
}

func TestContextCloseContextCanTimeOutWhileCloseContinues(t *testing.T) {
	ctx := openTestContext(t)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)

	runStarted := make(chan struct{})
	releaseRun := make(chan struct{})
	go func() {
		_ = pull.Run(context.Background(), func(socket *BoundSocket) error {
			close(runStarted)
			<-releaseRun
			return nil
		})
	}()
	select {
	case <-runStarted:
	case <-time.After(time.Second):
		t.Fatal("Run did not start")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := ctx.CloseContext(closeCtx); !errors.Is(err, ErrTimeout) {
		t.Fatalf("CloseContext err = %v, want ErrTimeout", err)
	}
	close(releaseRun)

	done := make(chan error, 1)
	go func() {
		done <- ctx.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("context close did not finish")
	}
}

// newMutedPair returns a PUSH of a new context whose PULL takes a few messages
// until it is read. The PULL outlives the context.
func newMutedPair(t *testing.T, endpoint string) (ctx *Context, push, pull *Socket) {
	t.Helper()
	ctx = openTestContext(t)
	key, err := ctx.ShareKey()
	if err != nil {
		t.Fatal(err)
	}
	other, err := OpenShared(key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeContext(t, other) })
	pull = newTestSocket(t, other, Pull, RecvHWM(1))
	push = newTestSocket(t, ctx, Push, SendHWM(1), LingerForever())
	if endpoint, err = pull.Bind(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	return ctx, push, pull
}

func TestContextCloseKeepsMessagesOfRunForLinger(t *testing.T) {
	ctx, push, pull := newMutedPair(t, "inproc://go-context-close-run")
	const count = 200
	err := push.Run(context.Background(), func(bound *BoundSocket) error {
		for i := range count {
			if err := bound.TrySend(String(strconv.Itoa(i))); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	closed := waitingCall(ctx.Close)
	for i := range count {
		assertRecvString(t, pull, strconv.Itoa(i))
	}
	if err := finishes(t, "Close", func() error { return <-closed }); err != nil {
		t.Fatal(err)
	}
}

func TestContextCloseEndsAllCallsAtOnce(t *testing.T) {
	ctx := openTestContext(t)
	const receivers = 20
	ended := make(chan error, receivers)
	for range receivers {
		waiting := newTestSocket(t, ctx, Pull)
		go func() {
			_, err := waiting.Recv(context.Background())
			ended <- err
		}()
	}
	busy := newTestSocket(t, ctx, Pull)
	release := make(chan struct{})
	running := waitingCall(func() error {
		return busy.Run(context.Background(), func(*BoundSocket) error {
			<-release
			return nil
		})
	})

	closed := waitingCall(ctx.Close)
	for range receivers {
		err := finishes(t, "Recv", func() error { return <-ended })
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Recv err = %v, want ErrClosed", err)
		}
	}
	close(release)
	for what, done := range map[string]<-chan error{"Run": running, "Close": closed} {
		if err := finishes(t, what, func() error { return <-done }); err != nil {
			t.Fatal(err)
		}
	}
}
