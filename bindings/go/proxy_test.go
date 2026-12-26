package omq

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"
)

func TestProxyCapturePauseResumeAndTerminate(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	frontend := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, frontend)
	backend := newTestSocket(t, ctx, Push)
	defer closeSocket(t, backend)
	source := newTestSocket(t, ctx, Push)
	defer closeSocket(t, source)
	sink := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, sink)
	capture := newTestSocket(t, ctx, Push)
	defer closeSocket(t, capture)
	captureSink := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, captureSink)
	controlProxy := newTestSocket(t, ctx, Rep)
	defer closeSocket(t, controlProxy)
	controlClient := newTestSocket(t, ctx, Req)
	defer closeSocket(t, controlClient)

	frontendEndpoint, err := frontend.Bind("inproc://go-proxy-control-fe")
	if err != nil {
		t.Fatal(err)
	}
	backendEndpoint, err := sink.Bind("inproc://go-proxy-control-be")
	if err != nil {
		t.Fatal(err)
	}
	captureEndpoint, err := captureSink.Bind("inproc://go-proxy-control-capture")
	if err != nil {
		t.Fatal(err)
	}
	controlEndpoint, err := controlProxy.Bind("inproc://go-proxy-control")
	if err != nil {
		t.Fatal(err)
	}
	if err := source.Connect(frontendEndpoint); err != nil {
		t.Fatal(err)
	}
	if err := backend.Connect(backendEndpoint); err != nil {
		t.Fatal(err)
	}
	if err := capture.Connect(captureEndpoint); err != nil {
		t.Fatal(err)
	}
	if err := controlClient.Connect(controlEndpoint); err != nil {
		t.Fatal(err)
	}

	proxyCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	proxyErr := make(chan error, 1)
	go func() {
		proxyErr <- Proxy(proxyCtx, frontend, backend, ProxyOptions{
			Capture: capture,
			Control: controlProxy,
		})
	}()

	sendProxyCommand(t, controlClient, "PAUSE", true)
	if err := source.SendTimeout(String("held"), time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := sink.RecvTimeout(100 * time.Millisecond); err == nil {
		t.Fatal("proxy forwarded while paused")
	}
	sendProxyCommand(t, controlClient, "RESUME", true)
	assertRecvString(t, sink, "held")
	assertRecvString(t, captureSink, "held")

	sendProxyCommand(t, controlClient, "TERMINATE", false)
	select {
	case err := <-proxyErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("proxy did not terminate")
	}
}

func sendProxyCommand(t *testing.T, control *Socket, command string, expectReply bool) {
	t.Helper()
	if err := control.SendTimeout(String(command), time.Second); err != nil {
		t.Fatal(err)
	}
	if !expectReply {
		return
	}
	if _, err := control.RecvTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
}

// newProxyChain returns a client whose messages go through frontend and backend
// to a server. Each socket holds only a few messages.
func newProxyChain(t *testing.T, ctx *Context, types [4]SocketType) (client, frontend, backend, server *Socket) {
	t.Helper()
	var sockets [4]*Socket
	for i, socketType := range types {
		sockets[i] = newTestSocket(t, ctx, socketType, SendHWM(1), RecvHWM(1))
	}
	for i := 0; i < 4; i += 2 {
		endpoint, err := sockets[i+1].Bind("inproc://" + t.Name() + strconv.Itoa(i))
		if err != nil {
			t.Fatal(err)
		}
		if err := sockets[i].Connect(endpoint); err != nil {
			t.Fatal(err)
		}
	}
	return sockets[0], sockets[1], sockets[2], sockets[3]
}

// sendUntilMuted sends numbers until no socket of the way takes another one.
func sendUntilMuted(t *testing.T, socket *Socket) (sent int) {
	t.Helper()
	for {
		err := socket.SendTimeout(String(strconv.Itoa(sent)), 100*time.Millisecond)
		if errors.Is(err, ErrTimeout) {
			return sent
		}
		if err != nil {
			t.Fatal(err)
		}
		sent++
	}
}

func TestProxyForwardsOneWayWhileTheOtherIsMuted(t *testing.T) {
	ctx := openTestContext(t)
	client, frontend, backend, server := newProxyChain(t, ctx, [4]SocketType{Pair, Pair, Pair, Pair})
	proxyCtx, cancel := context.WithCancel(context.Background())
	proxyErr := make(chan error, 1)
	go func() { proxyErr <- Proxy(proxyCtx, frontend, backend, ProxyOptions{}) }()

	sent := sendUntilMuted(t, client)
	if err := server.SendTimeout(String("answer"), time.Second); err != nil {
		t.Fatal(err)
	}
	assertRecvString(t, client, "answer")
	for i := range sent {
		assertRecvString(t, server, strconv.Itoa(i))
	}
	cancel()
	if err := finishes(t, "Proxy", func() error { return <-proxyErr }); !errors.Is(err, ErrCanceled) {
		t.Fatalf("Proxy err = %v, want ErrCanceled", err)
	}
	closeContext(t, ctx)
}

func TestProxyEndsWhileMutedWithoutLosingMessages(t *testing.T) {
	ctx := openTestContext(t)
	client, frontend, backend, server := newProxyChain(t, ctx, [4]SocketType{Push, Pull, Push, Pull})
	control := newTestSocket(t, ctx, Pull)
	controlClient := newTestSocket(t, ctx, Push)
	endpoint, err := control.Bind("inproc://go-proxy-end-while-muted")
	if err != nil {
		t.Fatal(err)
	}
	if err := controlClient.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	proxyErr := make(chan error, 1)
	go func() {
		proxyErr <- Proxy(context.Background(), frontend, backend, ProxyOptions{Control: control})
	}()

	sent := sendUntilMuted(t, client)
	sendProxyCommand(t, controlClient, "TERMINATE", false)
	if err := finishes(t, "Proxy", func() error { return <-proxyErr }); err != nil {
		t.Fatal(err)
	}

	// The proxy forwarded some of them. The others are still in front of it.
	next := 0
	for _, socket := range []*Socket{server, frontend} {
		for {
			msg, err := socket.RecvTimeout(100 * time.Millisecond)
			if errors.Is(err, ErrTimeout) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := msg.String(); got != strconv.Itoa(next) {
				t.Fatalf("message = %q, want %d", got, next)
			}
			next++
		}
	}
	if next != sent {
		t.Fatalf("received %d messages, want %d", next, sent)
	}
	closeContext(t, ctx)
}

func TestProxyReturnsMessageWhenItsTargetCloses(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	client, frontend, _, _ := newProxyChain(t, ctx, [4]SocketType{Push, Pull, Push, Pull})
	backend := newTestSocket(t, ctx, Push)
	proxyErr := make(chan error, 1)
	go func() {
		proxyErr <- Proxy(context.Background(), frontend, backend, ProxyOptions{})
	}()

	// Without a peer, backend takes none of them.
	sent := sendUntilMuted(t, client)
	closeSocket(t, backend)
	if err := finishes(t, "Proxy", func() error { return <-proxyErr }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Proxy err = %v, want ErrClosed", err)
	}
	for i := range sent {
		assertRecvString(t, frontend, strconv.Itoa(i))
	}
}
