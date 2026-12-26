package omq

import (
	"errors"
	"strconv"
	"testing"
	"time"
)

func TestPubSubPrefixFilter(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pub := newTestSocket(t, ctx, Pub)
	defer closeSocket(t, pub)
	sub := newTestSocket(t, ctx, Sub)
	defer closeSocket(t, sub)

	endpoint, err := pub.Bind("tcp://127.0.0.1:*")
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.SubscribeString("weather/"); err != nil {
		t.Fatal(err)
	}
	if err := sub.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if _, err := pub.WaitSubscribedTimeout(1, 5*time.Second); err != nil {
		t.Fatal(err)
	}

	if err := pub.SendTimeout(String("sports/score-12"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := pub.SendTimeout(String("weather/sunny"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := pub.SendTimeout(String("weather/rain"), time.Second); err != nil {
		t.Fatal(err)
	}
	assertRecvString(t, sub, "weather/sunny")
	assertRecvString(t, sub, "weather/rain")
	if _, err := sub.TryRecv(); !errors.Is(err, ErrAgain) {
		t.Fatalf("TryRecv err = %v, want ErrAgain", err)
	}
}

func TestPubSubUnsubscribeDropsTopic(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pub := newTestSocket(t, ctx, Pub)
	defer closeSocket(t, pub)
	sub := newTestSocket(t, ctx, Sub)
	defer closeSocket(t, sub)

	endpoint, err := pub.Bind("tcp://127.0.0.1:*")
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.SubscribeString("a"); err != nil {
		t.Fatal(err)
	}
	if err := sub.SubscribeString("b"); err != nil {
		t.Fatal(err)
	}
	if err := sub.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if _, err := pub.WaitSubscribedTimeout(2, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := sub.UnsubscribeString("a"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)

	if err := pub.SendTimeout(String("a-one"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := pub.SendTimeout(String("b-two"), time.Second); err != nil {
		t.Fatal(err)
	}
	assertRecvString(t, sub, "b-two")
	if _, err := sub.TryRecv(); !errors.Is(err, ErrAgain) {
		t.Fatalf("TryRecv err = %v, want ErrAgain", err)
	}
}

func TestXPubReceivesSubscriptionFrame(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	xpub := newTestSocket(t, ctx, XPub)
	defer closeSocket(t, xpub)
	xsub := newTestSocket(t, ctx, XSub)
	defer closeSocket(t, xsub)

	endpoint, err := xpub.Bind("tcp://127.0.0.1:*")
	if err != nil {
		t.Fatal(err)
	}
	if err := xsub.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := xsub.Subscribe(nil); err != nil {
		t.Fatal(err)
	}

	subscription, err := xpub.RecvTimeout(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	frame, ok := subscription.BytesOK()
	if !ok || len(frame) != 1 || frame[0] != 1 {
		t.Fatalf("subscription frame = %v/%v, want [1]/true", frame, ok)
	}
}

func TestXPubReportsFirstSubscribeAndLastCancel(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	xpub, a, b := newXPubWithTwoSubs(t, ctx)
	defer closeSocket(t, xpub)
	defer closeSocket(t, a)
	defer closeSocket(t, b)

	mustDo(t, a.SubscribeString("news"))
	assertRecvString(t, xpub, "\x01news")
	mustDo(t, b.SubscribeString("news"))
	mustDo(t, b.SubscribeString("b"))
	assertRecvString(t, xpub, "\x01b")
	mustDo(t, a.UnsubscribeString("news"))
	mustDo(t, b.UnsubscribeString("news"))
	assertRecvString(t, xpub, "\x00news")
}

func TestXPubVerboserReportsEverySubscribeAndCancel(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	xpub, a, b := newXPubWithTwoSubs(t, ctx, XPubVerboser(true))
	defer closeSocket(t, xpub)
	defer closeSocket(t, a)
	defer closeSocket(t, b)

	mustDo(t, a.SubscribeString("news"))
	mustDo(t, b.SubscribeString("news"))
	assertRecvString(t, xpub, "\x01news")
	assertRecvString(t, xpub, "\x01news")
	mustDo(t, a.UnsubscribeString("news"))
	assertRecvString(t, xpub, "\x00news")
}

func newXPubWithTwoSubs(t *testing.T, ctx *Context, options ...SocketOption) (*Socket, *Socket, *Socket) {
	t.Helper()
	xpub, err := ctx.Socket(XPub, options...)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := xpub.Bind("tcp://127.0.0.1:*")
	if err != nil {
		t.Fatal(err)
	}
	a := newTestSocket(t, ctx, Sub)
	b := newTestSocket(t, ctx, Sub)
	mustDo(t, a.Connect(endpoint))
	mustDo(t, b.Connect(endpoint))
	if _, err := xpub.WaitConnectedTimeout(2, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	return xpub, a, b
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestMaxPeerSubscriptionsIgnoresExtraSubscription(t *testing.T) {
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	xpub, err := ctx.Socket(XPub, MaxPeerSubscriptions(1))
	if err != nil {
		t.Fatal(err)
	}
	defer closeSocket(t, xpub)
	sub := newTestSocket(t, ctx, Sub)
	defer closeSocket(t, sub)

	endpoint, err := xpub.Bind("tcp://127.0.0.1:*")
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.SubscribeString("a"); err != nil {
		t.Fatal(err)
	}
	if err := sub.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	assertRecvString(t, xpub, "\x01a")

	// "b" is over the limit, so XPUB never sees it. The cancel that follows
	// on the same connection proves XPUB got past it.
	if err := sub.SubscribeString("b"); err != nil {
		t.Fatal(err)
	}
	if err := sub.UnsubscribeString("a"); err != nil {
		t.Fatal(err)
	}
	assertRecvString(t, xpub, "\x00a")
}

func assertRecvString(t *testing.T, socket *Socket, want string) {
	t.Helper()
	msg, err := socket.RecvTimeout(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := msg.String(); got != want {
		t.Fatalf("message = %q, want %q", got, want)
	}
}

// The burst fits into the send HWM, so the publisher must not drop any of it.
func TestPubBurstOverWebSocketArrivesInOrder(t *testing.T) {
	const count = 900
	ctx := openTestContext(t)
	defer closeContext(t, ctx)

	pub := newTestSocket(t, ctx, Pub)
	defer closeSocket(t, pub)
	sub := newTestSocket(t, ctx, Sub)
	defer closeSocket(t, sub)

	endpoint, err := pub.Bind("ws://127.0.0.1:*/")
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.SubscribeString(""); err != nil {
		t.Fatal(err)
	}
	if err := sub.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if _, err := pub.WaitSubscribedTimeout(1, 5*time.Second); err != nil {
		t.Fatal(err)
	}

	for i := range count {
		if err := pub.SendTimeout(String(strconv.Itoa(i)), 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	for i := range count {
		assertRecvString(t, sub, strconv.Itoa(i))
	}
}
