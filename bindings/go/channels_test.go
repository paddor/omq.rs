package omq

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

func TestChannelsReportReceiveOverrun(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	bound, err := pull.Bind("inproc://go-channel-overrun")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	channels, err := pull.Channels(runCtx, ChannelOptions{
		Capacity:      1,
		OverrunPolicy: OverrunReturnError,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer channels.Close()

	if err := push.SendTimeout(String("one"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := push.SendTimeout(String("two"), time.Second); err != nil {
		t.Fatal(err)
	}

	select {
	case err, ok := <-channels.Errors:
		if !ok {
			t.Fatal("Errors closed before overrun")
		}
		if err == nil {
			t.Fatal("overrun error is nil")
		}
	case <-runCtx.Done():
		t.Fatal(runCtx.Err())
	}
	channels.Close()
	assertRecvString(t, pull, "two")
}

func TestChannelsCloseReturnsMessageThatFoundRxFull(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)
	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)
	bound, err := pull.Bind("inproc://go-channel-close-full")
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(bound); err != nil {
		t.Fatal(err)
	}
	channels, err := pull.Channels(context.Background(), ChannelOptions{Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		if err := push.SendTimeout(String(strconv.Itoa(i)), time.Second); err != nil {
			t.Fatal(err)
		}
	}
	// The worker holds the second message soon. Without that the test proves
	// nothing, but passes.
	time.Sleep(20 * time.Millisecond)
	channels.Close()

	for msg := range channels.Rx {
		if got := msg.String(); got != "0" {
			t.Fatalf("Rx has %q, want 0", got)
		}
	}
	for i := 1; i < 4; i++ {
		assertRecvString(t, pull, strconv.Itoa(i))
	}
}

func TestChannelsCloseClosesErrors(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pull := newTestSocket(t, ctx, Pull)
	defer closeSocket(t, pull)

	runCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	channels, err := pull.Channels(runCtx, ChannelOptions{Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	channels.Close()

	select {
	case err, ok := <-channels.Errors:
		if ok {
			t.Fatalf("Errors retained an unexpected worker error: %v", err)
		}
	default:
		t.Fatal("Errors not closed")
	}
}

func TestSendChannelBatchStopsBeforeDrainWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	tx := make(chan Message, 1)
	tx <- String("queued")
	errorsCh := make(chan error, 1)

	if sendChannelBatch(ctx, nil, tx, String("first"), errorsCh) {
		t.Fatal("sendChannelBatch reported success after cancel")
	}
	if got := len(tx); got != 1 {
		t.Fatalf("queued messages drained after cancel = %d, want 1", got)
	}
}

func TestSendRxBlockCancelSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		rx := make(chan Message)
		done := make(chan struct{})
		var ok bool
		var err error

		go func() {
			ok, err = sendRx(ctx, rx, String("blocked"), OverrunBlock)
			close(done)
		}()

		synctest.Wait()
		select {
		case <-done:
			t.Fatal("sendRx returned before cancellation")
		default:
		}

		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("sendRx did not return after cancellation")
		}
		if ok {
			t.Fatal("sendRx reported success after cancellation")
		}
		if err != nil {
			t.Fatalf("sendRx err = %v", err)
		}
	})
}

func TestChannelsCloseStopsBusyTxWorker(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	push := newTestSocket(t, ctx, Push)
	defer closeSocket(t, push)

	runCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	channels, err := push.Channels(runCtx, ChannelOptions{Capacity: 128})
	if err != nil {
		t.Fatal(err)
	}
	defer channels.Close()

	for i := 0; i < 128; i++ {
		channels.Tx <- String("queued")
	}

	done := make(chan struct{})
	go func() {
		channels.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Channels.Close did not stop busy Tx worker")
	}
}

func TestSendRxKeepsMessageWithRoomAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rx := make(chan Message, 100)
	for range cap(rx) {
		if _, err := sendRx(ctx, rx, String("received"), OverrunBlock); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(rx); got != cap(rx) {
		t.Fatalf("Rx kept %d of %d received messages", got, cap(rx))
	}
}

func TestChannelsDropOnlyTheMessageThatCannotBeSent(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	router := newTestSocket(t, ctx, Router, RouterMandatory(true))
	defer closeSocket(t, router)
	dealer := newTestSocket(t, ctx, Dealer, Identity([]byte("dealer")))
	defer closeSocket(t, dealer)
	endpoint, err := router.Bind("inproc://go-channels-refused-message")
	if err != nil {
		t.Fatal(err)
	}
	if err := dealer.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := dealer.SendTimeout(String("hello"), time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := router.RecvTimeout(5 * time.Second); err != nil {
		t.Fatal(err)
	}

	to := func(peer string, body string) Message { return Multipart([]byte(peer), []byte(body)) }
	batch := []Message{to("dealer", "0"), to("dealer", "1"), to("nobody", "x"), to("dealer", "2")}
	sent, err := router.trySendBatch(batch)
	if sent != 2 || err == nil {
		t.Fatalf("trySendBatch = %d, %v, want 2 and an error", sent, err)
	}

	channels, err := router.Channels(context.Background(), ChannelOptions{Capacity: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer channels.Close()
	err = finishes(t, "Tx", func() error {
		for i := 2; i < 40; i++ {
			channels.Tx <- to("nobody", "x")
			channels.Tx <- to("dealer", strconv.Itoa(i))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 40 {
		assertRecvString(t, dealer, strconv.Itoa(i))
	}
	if err := <-channels.Errors; err == nil {
		t.Fatal("no error for the messages to nobody")
	}
}

func TestChannelsEndWithTheirSocket(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)
	socket := newTestSocket(t, ctx, Pair)
	channels, err := socket.Channels(context.Background(), ChannelOptions{})
	if err != nil {
		t.Fatal(err)
	}
	closeSocket(t, socket)

	err = finishes(t, "a channel worker", func() error {
		for err := range channels.Errors {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
