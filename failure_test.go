package websocket

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// The server sends messages and closes. Writing fails while the handler is still
// busy, and what had already arrived must be delivered anyway.
func TestArrivedMessagesSurviveWriteError(t *testing.T) {
	const total = 200
	cs := newConnServer(t)
	config := DefaultConfig()
	config.RouterConfig.OrderedDispatch = true
	client := NewClient(cs.url, config)
	defer client.Close()

	var got atomic.Int32
	client.Subscribe(websocket.TextMessage, func(int, []byte) {
		got.Add(1)
		time.Sleep(2 * time.Millisecond)
	})
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	server := cs.accept(t)
	for range total {
		if err := server.WriteMessage(websocket.TextMessage, make([]byte, 1000)); err != nil {
			t.Fatal(err)
		}
	}
	server.Close()
	for range 10 {
		time.Sleep(10 * time.Millisecond)
		client.Send(websocket.TextMessage, []byte("x"))
	}
	waitFor(t, "the loss to be noticed", func() bool { return !client.IsConnected() })
	if n := got.Load(); n != total {
		t.Errorf("received %d of %d messages", n, total)
	}
}

func TestMessageRefusedAfterCloseFrameIsSentLater(t *testing.T) {
	cs := newConnServer(t)
	client := NewClientWithReconnect(cs.url, DefaultConfig(), fastReconnect())
	defer client.Close()
	first := cs.accept(t)
	waitFor(t, "the connection", client.IsConnected)

	client.mu.RLock()
	conn := client.session.conn
	client.mu.RUnlock()
	if err := conn.WriteControl(websocket.CloseMessage, nil, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	client.Send(websocket.TextMessage, []byte("kept"))
	waitFor(t, "the write loop to take the message", func() bool { return len(client.router.sendQueue) == 0 })
	time.Sleep(20 * time.Millisecond)
	first.Close()

	second := cs.accept(t)
	_ = second.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, data, err := second.ReadMessage(); err != nil || string(data) != "kept" {
		t.Errorf("got %q, %v", data, err)
	}
}

func TestStoppedSessionKeepsTheMessage(t *testing.T) {
	r := NewRouter(DefaultRouterConfig())
	defer r.Shutdown()
	s := newSession(nil)
	s.markStopped()
	r.unsent = &sendMessage{messageType: websocket.TextMessage, data: []byte("kept")}
	if _, ok := r.nextMessage(s); ok || r.unsent == nil {
		t.Errorf("ok = %v, unsent = %v", ok, r.unsent)
	}
}

func TestServerThatClosesAtOnceUsesUpRetries(t *testing.T) {
	cs := newConnServer(t)
	stop := make(chan struct{})
	defer close(stop)
	var accepted atomic.Int32
	go func() {
		for {
			select {
			case conn := <-cs.conns:
				accepted.Add(1)
				conn.Close()
			case <-stop:
				return
			}
		}
	}()

	var delays []time.Duration
	failed := make(chan error, 1)
	client := NewClientWithReconnect(cs.url, DefaultConfig(), ReconnectConfig{
		InitialDelay:      50 * time.Millisecond,
		MaxDelay:          time.Second,
		Multiplier:        3,
		MaxRetries:        3,
		OnReconnecting:    func(_ int, d time.Duration) { delays = append(delays, d) },
		OnReconnectFailed: func(err error) { failed <- err },
	})
	defer client.Close()
	receive(t, failed, "OnReconnectFailed")
	if n := accepted.Load(); n != 3 {
		t.Errorf("%d connections, want 3", n)
	}
	if len(delays) != 3 || delays[1] <= delays[0] || delays[2] <= delays[1] {
		t.Errorf("delays do not grow: %v", delays)
	}
}

func TestRetriesStartAgainAfterLastingConnection(t *testing.T) {
	cs := newConnServer(t)
	attempts := make(chan int, 10)
	config := fastReconnect()
	config.MaxRetries = 2
	config.OnReconnected = func(n int) { attempts <- n }
	client := NewClientWithReconnect(cs.url, DefaultConfig(), config)
	defer client.Close()
	for range 4 {
		conn := cs.accept(t)
		if n := receive(t, attempts, "OnReconnected"); n != 1 {
			t.Fatalf("connected on attempt %d, want 1", n)
		}
		time.Sleep(10 * config.InitialDelay)
		conn.Close()
	}
}

func TestReconnectConfigDefaults(t *testing.T) {
	def := DefaultReconnectConfig()
	c := ReconnectConfig{MaxRetries: 7}
	c.setDefaults()
	if c.InitialDelay != def.InitialDelay || c.MaxDelay != def.MaxDelay || c.Multiplier != def.Multiplier || c.MaxRetries != 7 {
		t.Errorf("got %+v", c)
	}
	c = ReconnectConfig{InitialDelay: 1, MaxDelay: 2, Multiplier: 1}
	c.setDefaults()
	if c.InitialDelay != 1 || c.MaxDelay != 2 || c.Multiplier != 1 {
		t.Errorf("set values were changed: %+v", c)
	}
}

func TestFailedConnectHandsOverToReconnect(t *testing.T) {
	var requests atomic.Int32
	var upgrader websocket.Upgrader
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 2 {
			http.Error(w, "not now", http.StatusServiceUnavailable)
			return
		}
		if conn, err := upgrader.Upgrade(w, r, nil); err == nil {
			defer conn.Close()
			_, _, _ = conn.ReadMessage()
		}
	}))
	defer server.Close()
	client := NewClientWithReconnect("ws"+strings.TrimPrefix(server.URL, "http"), DefaultConfig(), fastReconnect())
	defer client.Close()
	waitFor(t, "the connection", client.IsConnected)

	if err := client.Connect(context.Background()); err == nil {
		t.Fatal("Connect succeeded, want an error")
	}
	waitFor(t, "the reconnect", client.IsConnected)
	if n := requests.Load(); n != 3 {
		t.Errorf("%d requests, want 3", n)
	}
}

func TestCancelledConnectKeepsTheConnection(t *testing.T) {
	cs := newConnServer(t)
	client := NewClient(cs.url, DefaultConfig())
	defer client.Close()
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	peer := cs.accept(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 50 { // the outcome used to depend on chance
		if err := client.Connect(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Connect returned %v", err)
		}
	}
	client.Send(websocket.TextMessage, []byte("still here"))
	_ = peer.SetReadDeadline(time.Now().Add(testTimeout))
	if _, data, err := peer.ReadMessage(); err != nil || string(data) != "still here" {
		t.Fatalf("got %q, %v", data, err)
	}
}
