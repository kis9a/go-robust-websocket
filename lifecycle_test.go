package websocket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestServerDropStartsReconnect(t *testing.T) {
	server := newConnServer(t)
	reconnected := make(chan int, 16)
	rc := fastReconnect()
	rc.OnReconnected = func(attempt int) { reconnected <- attempt }
	client := NewClientWithReconnect(server.url, DefaultConfig(), rc)
	defer client.Close()

	received := make(chan string, 1)
	client.Subscribe(websocket.TextMessage, func(_ int, data []byte) { received <- string(data) })

	first := server.accept(t)
	receive(t, reconnected, "the first connection")
	first.Close()

	second := server.accept(t)
	receive(t, reconnected, "OnReconnected after the drop")
	if err := second.WriteMessage(websocket.TextMessage, []byte("again")); err != nil {
		t.Fatal(err)
	}
	if got := receive(t, received, "a message on the new connection"); got != "again" {
		t.Errorf("got %q", got)
	}
}

func TestServerDropClearsIsConnected(t *testing.T) {
	server := newConnServer(t)
	client := NewClient(server.url, DefaultConfig())
	defer client.Close()
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	server.accept(t).Close()
	waitFor(t, "IsConnected reports false", func() bool { return !client.IsConnected() })
}

// A peer that keeps the TCP connection open but never answers must be noticed
// through the missing pong.
func TestStalledServerStartsReconnect(t *testing.T) {
	server := newConnServer(t)
	config := DefaultConfig()
	config.RouterConfig.PingInterval = 20 * time.Millisecond
	config.RouterConfig.PongWait = 100 * time.Millisecond
	client := NewClientWithReconnect(server.url, config, fastReconnect())
	defer client.Close()

	server.accept(t) // never read, so no pong is sent
	server.accept(t)
}

// A peer that sends but never reads blocks our writes once the TCP buffers are
// full. Incoming data keeps the read side alive, so the ping has to notice.
func TestBlockedWriteStartsReconnect(t *testing.T) {
	server := newConnServer(t)
	config := DefaultConfig()
	config.RouterConfig.PingInterval = 20 * time.Millisecond
	config.RouterConfig.PongWait = 200 * time.Millisecond
	client := NewClientWithReconnect(server.url, config, fastReconnect())
	defer client.Close()

	first := server.accept(t)
	go func() {
		for first.WriteMessage(websocket.TextMessage, []byte("tick")) == nil {
			time.Sleep(5 * time.Millisecond)
		}
	}()
	client.Send(websocket.BinaryMessage, make([]byte, 64<<20))
	server.accept(t)
}

// Without pings no pong will come, so silence is not a sign of a dead peer.
func TestIdleConnectionSurvivesWithoutPings(t *testing.T) {
	server := newConnServer(t)
	config := DefaultConfig()
	config.RouterConfig.PingInterval = 0
	config.RouterConfig.PongWait = 20 * time.Millisecond
	client := NewClient(server.url, config)
	defer client.Close()
	received := make(chan struct{}, 1)
	client.Subscribe(websocket.TextMessage, func(int, []byte) { received <- struct{}{} })
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	conn := server.accept(t)
	time.Sleep(100 * time.Millisecond) // the idle period under test
	if err := conn.WriteMessage(websocket.TextMessage, []byte("late")); err != nil {
		t.Fatal(err)
	}
	receive(t, received, "a message after an idle period")
}

func TestReconnectKeepsOneSetOfLoops(t *testing.T) {
	server := newConnServer(t)
	reconnected := make(chan int, 16)
	rc := fastReconnect()
	rc.OnReconnected = func(attempt int) { reconnected <- attempt }
	client := NewClientWithReconnect(server.url, DefaultConfig(), rc)
	defer client.Close()

	receive(t, reconnected, "the first connection")
	conn := server.accept(t)
	for i := 0; i < 20; i++ {
		client.HandleDisconnect()
		receive(t, reconnected, "a reconnection")
		conn = server.accept(t)
	}

	for _, loop := range []string{"readLoop", "writeLoop", "pingLoop"} {
		waitFor(t, "exactly one "+loop+" is running", func() bool {
			return goroutinesIn("(*Router)."+loop) == 1
		})
	}

	// More than one writer would also mix up the order of sent messages.
	const messages = 200
	for i := 0; i < messages; i++ {
		if !client.Send(websocket.TextMessage, []byte(fmt.Sprint(i))) {
			t.Fatalf("Send %d was refused", i)
		}
	}
	_ = conn.SetReadDeadline(time.Now().Add(testTimeout))
	for i := 0; i < messages; i++ {
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != fmt.Sprint(i) {
			t.Fatalf("message %d arrived as %s", i, data)
		}
	}
}

func TestManualConnectIsNotReplacedByInitialConnect(t *testing.T) {
	server := newConnServer(t)
	rc := fastReconnect()
	rc.InitialDelay, rc.MaxDelay = 100*time.Millisecond, 100*time.Millisecond
	client := NewClientWithReconnect(server.url, DefaultConfig(), rc)
	defer client.Close()
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	server.accept(t)
	select {
	case conn := <-server.conns:
		conn.Close()
		t.Fatal("a healthy connection was replaced")
	case <-time.After(400 * time.Millisecond):
	}
}

func TestMessagesQueuedWhileDisconnectedAreSentAfterReconnect(t *testing.T) {
	server := newConnServer(t)
	rc := fastReconnect()
	waiting := make(chan struct{})
	attempts := 0
	rc.OnReconnecting = func(int, time.Duration) {
		if attempts++; attempts == 2 {
			<-waiting // hold the reconnection until the messages are queued
		}
	}
	connected := make(chan struct{}, 2)
	rc.OnReconnected = func(int) { connected <- struct{}{} }
	client := NewClientWithReconnect(server.url, DefaultConfig(), rc)
	defer client.Close()

	receive(t, connected, "the first connection")
	server.accept(t).Close()
	waitFor(t, "the drop is noticed", func() bool { return !client.IsConnected() })
	for i := 0; i < 10; i++ {
		if !client.Send(websocket.TextMessage, []byte(fmt.Sprint(i))) {
			t.Fatalf("Send %d was refused", i)
		}
	}
	close(waiting)

	conn := server.accept(t)
	_ = conn.SetReadDeadline(time.Now().Add(testTimeout))
	for i := 0; i < 10; i++ {
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != fmt.Sprint(i) {
			t.Fatalf("message %d arrived as %s", i, data)
		}
	}
}

func TestCancelledConnectLeavesNoConnection(t *testing.T) {
	arrived := make(chan struct{})
	release := make(chan struct{})
	result := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(arrived)
		<-release
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			result <- nil // the client is already gone
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _, err = conn.ReadMessage()
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			result <- errors.New("the abandoned connection is still open")
			return
		}
		result <- nil
	}))
	defer server.Close()

	client := NewClient("ws"+strings.TrimPrefix(server.URL, "http"), DefaultConfig())
	defer client.Close()
	ctx, cancel := context.WithCancel(context.Background())
	connectErr := make(chan error, 1)
	go func() { connectErr <- client.Connect(ctx) }()
	receive(t, arrived, "the handshake request")
	cancel()
	if err := receive(t, connectErr, "Connect to return"); !errors.Is(err, context.Canceled) {
		t.Errorf("Connect returned %v", err)
	}
	close(release)
	if err := receive(t, result, "the server side"); err != nil {
		t.Error(err)
	}
}

// silentListener accepts TCP connections and never answers the handshake.
func silentListener(t *testing.T) (url string, accepted <-chan net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan net.Conn, 64)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			ch <- conn
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return "ws://" + ln.Addr().String(), ch
}

func TestCloseDoesNotWaitForPendingHandshake(t *testing.T) {
	url, accepted := silentListener(t)
	config := DefaultConfig()
	config.HandshakeTimeout = time.Minute
	client := NewClientWithReconnect(url, config, fastReconnect())
	conn := receive(t, accepted, "the handshake to start")
	defer conn.Close()

	done := make(chan struct{})
	go func() {
		client.IsConnected()
		client.Close()
		close(done)
	}()
	receive(t, done, "IsConnected and Close during a handshake")
}

func TestReconnectWithoutHandshakeTimeout(t *testing.T) {
	server := newConnServer(t)
	config := DefaultConfig()
	config.HandshakeTimeout = 0 // no limit, as in gorilla/websocket
	client := NewClientWithReconnect(server.url, config, fastReconnect())
	defer client.Close()
	waitFor(t, "the client is connected", client.IsConnected)
}

func TestConnectAfterCloseFails(t *testing.T) {
	server := newConnServer(t)
	client := NewClient(server.url, DefaultConfig())
	client.Close()
	if err := client.Connect(context.Background()); !errors.Is(err, ErrReconnectStopped) {
		t.Errorf("Connect after Close returned %v", err)
	}
	if client.IsConnected() {
		t.Error("a closed client reports a connection")
	}
}

func TestCloseSendsNormalClosure(t *testing.T) {
	server := newConnServer(t)
	client := NewClient(server.url, DefaultConfig())
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	conn := server.accept(t)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(testTimeout))
	if _, _, err := conn.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseNormalClosure) {
		t.Errorf("the server saw %v", err)
	}
	if err := client.Close(); err != nil {
		t.Errorf("second Close returned %v", err)
	}
}

func TestConcurrentUse(t *testing.T) {
	server := newConnServer(t)
	client := NewClientWithReconnect(server.url, DefaultConfig(), fastReconnect())
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			handler := func(int, []byte) {}
			for i := 0; i < 30; i++ {
				client.Subscribe(websocket.TextMessage, handler)
				client.Send(websocket.TextMessage, []byte("x"))
				client.IsConnected()
				_ = client.URL()
				if i%10 == g%10 {
					client.HandleDisconnect()
				}
				if i%10 == (g+5)%10 {
					ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
					_ = client.Connect(ctx)
					cancel()
				}
				client.Unsubscribe(websocket.TextMessage, handler)
				client.UnsubscribeAll(websocket.BinaryMessage)
			}
		}()
	}
	wg.Wait()
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client.Close()
		}()
	}
	wg.Wait()
	if client.IsConnected() {
		t.Error("connected after Close")
	}
}
