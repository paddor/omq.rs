package omq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// finishes fails the test if call has not returned after some seconds.
func finishes(t *testing.T, what string, call func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s is stuck", what)
		return nil
	}
}

// waitingCall runs call, which waits, in the background. It gives it some time
// to start. The tests pass too if that was too short.
func waitingCall(call func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- call() }()
	time.Sleep(20 * time.Millisecond)
	return done
}

func TestCallsBesideWaitingRecv(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pub := newTestSocket(t, ctx, Pub)
	defer closeSocket(t, pub)
	sub := newTestSocket(t, ctx, Sub)
	defer closeSocket(t, sub)
	endpoint, err := pub.Bind("inproc://go-calls-beside-recv")
	if err != nil {
		t.Fatal(err)
	}

	waiting := waitingCall(func() error {
		msg, err := sub.Recv(context.Background())
		if err == nil && msg.String() != "news" {
			err = fmt.Errorf("received %q", msg.String())
		}
		return err
	})
	for _, call := range []struct {
		name string
		run  func() error
		want error
	}{
		{"Connect", func() error { return sub.Connect(endpoint) }, nil},
		{"Subscribe", func() error { return sub.SubscribeString("") }, nil},
		{"TryRecv", func() error { _, err := sub.TryRecv(); return err }, ErrAgain},
		{"TryRecvInto", func() error { _, err := sub.TryRecvInto(nil); return err }, ErrAgain},
		{"RecvTimeout", func() error { _, err := sub.RecvTimeout(time.Millisecond); return err }, ErrTimeout},
		{"WaitSubscribed", func() error { _, err := pub.WaitSubscribedTimeout(1, 5*time.Second); return err }, nil},
		{"Send", func() error { return pub.TrySend(String("news")) }, nil},
	} {
		if err := finishes(t, call.name, call.run); !errors.Is(err, call.want) {
			t.Fatalf("%s: err = %v, want %v", call.name, err, call.want)
		}
	}
	if err := finishes(t, "Recv", func() error { return <-waiting }); err != nil {
		t.Fatal(err)
	}
}

func TestRepRecvTimeoutBesideWaitingRecv(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	rep := newTestSocket(t, ctx, Rep)
	recvCtx, cancel := context.WithCancel(context.Background())
	waiting := waitingCall(func() error { _, err := rep.Recv(recvCtx); return err })

	err := finishes(t, "RecvTimeout", func() error {
		_, err := rep.RecvTimeout(time.Millisecond)
		return err
	})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("RecvTimeout err = %v, want ErrTimeout", err)
	}
	cancel()
	if err := <-waiting; !errors.Is(err, ErrCanceled) {
		t.Fatalf("Recv err = %v, want ErrCanceled", err)
	}
}

func TestSendBesideWaitingRecv(t *testing.T) {
	for _, types := range [][2]SocketType{{Pair, Pair}, {Dealer, Dealer}, {Req, Rep}} {
		t.Run(types[0].String(), func(t *testing.T) {
			ctx := openTestContext(t)
			defer closeContext(t, ctx)
			peer := newTestSocket(t, ctx, types[1])
			defer closeSocket(t, peer)
			socket := newTestSocket(t, ctx, types[0])
			defer closeSocket(t, socket)
			endpoint, err := peer.Bind("inproc://go-send-beside-recv-" + types[0].String())
			if err != nil {
				t.Fatal(err)
			}
			if err := socket.Connect(endpoint); err != nil {
				t.Fatal(err)
			}

			waiting := waitingCall(func() error {
				_, err := socket.RecvTimeout(10 * time.Second)
				return err
			})
			err = finishes(t, "Send", func() error { return socket.Send(context.Background(), String("question")) })
			if err != nil {
				t.Fatal(err)
			}
			assertRecvString(t, peer, "question")
			if err := peer.SendTimeout(String("answer"), time.Second); err != nil {
				t.Fatal(err)
			}
			if err := finishes(t, "Recv", func() error { return <-waiting }); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCallsBesideWaitingSend(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	endpoint, err := pull.Bind("inproc://go-calls-beside-send")
	if err != nil {
		t.Fatal(err)
	}

	waiting := waitingCall(func() error { return push.Send(context.Background(), String("message")) })
	err = finishes(t, "TrySend", func() error { return push.TrySend(String("refused")) })
	if !errors.Is(err, ErrAgain) {
		t.Fatalf("TrySend err = %v, want ErrAgain", err)
	}
	if err := finishes(t, "Connect", func() error { return push.Connect(endpoint) }); err != nil {
		t.Fatal(err)
	}
	if err := finishes(t, "Send", func() error { return <-waiting }); err != nil {
		t.Fatal(err)
	}
	assertRecvString(t, pull, "message")
}

func TestConcurrentSendsAndReceives(t *testing.T) {
	const workers, count = 4, 500
	for _, scheme := range []string{"inproc", "tcp"} {
		t.Run(scheme, func(t *testing.T) {
			ctx := openTestContext(t)
			defer closeContext(t, ctx)
			// The small limits make both sides wait.
			pull := newTestSocket(t, ctx, Pull, RecvHWM(8))
			defer closeSocket(t, pull)
			push := newTestSocket(t, ctx, Push, SendHWM(8))
			defer closeSocket(t, push)
			endpoint := map[string]string{
				"inproc": "inproc://go-concurrent",
				"tcp":    "tcp://127.0.0.1:0",
			}[scheme]
			endpoint, err := pull.Bind(endpoint)
			if err != nil {
				t.Fatal(err)
			}
			if err := push.Connect(endpoint); err != nil {
				t.Fatal(err)
			}

			runCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			var received atomic.Int64
			var all sync.WaitGroup
			for worker := range workers {
				all.Go(func() {
					for i := range count {
						if err := push.Send(runCtx, Bytes([]byte{byte(worker), byte(i >> 8), byte(i)})); err != nil {
							t.Error("Send:", err)
							return
						}
					}
				})
				all.Go(func() {
					last := [workers]int{-1, -1, -1, -1}
					for received.Add(1) <= workers*count {
						msg, err := pull.Recv(runCtx)
						if err != nil {
							t.Error("Recv:", err)
							return
						}
						body := msg.Bytes()
						sender, i := body[0], int(body[1])<<8|int(body[2])
						if i <= last[sender] {
							t.Errorf("message %d of %d came after %d", i, sender, last[sender])
						}
						last[sender] = i
					}
				})
			}
			all.Wait()
			if _, err := pull.TryRecv(); !errors.Is(err, ErrAgain) {
				t.Errorf("TryRecv after the last message: err = %v, want ErrAgain", err)
			}
		})
	}
}

func TestChannelsSendAndReceive(t *testing.T) {
	for _, types := range [][2]SocketType{{Pair, Pair}, {Dealer, Dealer}, {Req, Rep}} {
		t.Run(types[0].String(), func(t *testing.T) {
			ctx := openTestContext(t)
			defer closeContext(t, ctx)
			var ends [2]*SocketChannels
			var sockets [2]*Socket
			endpoint := "inproc://go-channels-both-ways-" + types[0].String()
			for i, socketType := range types {
				sockets[i] = newTestSocket(t, ctx, socketType)
			}
			if _, err := sockets[1].Bind(endpoint); err != nil {
				t.Fatal(err)
			}
			if err := sockets[0].Connect(endpoint); err != nil {
				t.Fatal(err)
			}
			for i, socket := range sockets {
				channels, err := socket.Channels(context.Background(), ChannelOptions{Capacity: 4})
				if err != nil {
					t.Fatal(err)
				}
				ends[i] = channels
			}
			// Both receives wait by then.
			time.Sleep(20 * time.Millisecond)

			for round := range 3 {
				err := finishes(t, "exchange", func() error {
					question := fmt.Sprint("question ", round)
					ends[0].Tx <- String(question)
					msg, ok := <-ends[1].Rx
					if !ok || msg.String() != question {
						return fmt.Errorf("received %q, open %v", msg.String(), ok)
					}
					ends[1].Tx <- String("answer")
					if msg, ok = <-ends[0].Rx; !ok || msg.String() != "answer" {
						return fmt.Errorf("received %q, open %v", msg.String(), ok)
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			for i := range ends {
				ends[i].Close()
				closeSocket(t, sockets[i])
			}
		})
	}
}
