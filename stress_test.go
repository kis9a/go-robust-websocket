package websocket

import (
	"math/rand"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestStressReconnect runs against a server that refuses, delays, stalls and
// drops connections at random, and checks that nothing is left behind.
func TestStressReconnect(t *testing.T) {
	const wantReconnects = 300
	before := runtime.NumGoroutine()

	var upgrader websocket.Upgrader
	var refused, delayed, stalled, closed, cut atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pause := time.Duration(rand.Intn(5)) * time.Millisecond
		if rand.Intn(5) == 0 {
			refused.Add(1)
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		if rand.Intn(5) == 0 {
			delayed.Add(1)
			time.Sleep(pause)
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		if rand.Intn(10) == 0 {
			// Do not read, so no pong is sent, until the client gives up.
			stalled.Add(1)
			<-time.After(150 * time.Millisecond)
			return
		}
		go func() {
			time.Sleep(pause)
			if rand.Intn(2) == 0 {
				closed.Add(1)
				msg := websocket.FormatCloseMessage(websocket.CloseGoingAway, "")
				_ = conn.WriteControl(websocket.CloseMessage, msg, time.Now().Add(time.Second))
			} else {
				cut.Add(1)
			}
			conn.Close()
		}()
		for {
			messageType, data, err := conn.ReadMessage()
			if err != nil || conn.WriteMessage(messageType, data) != nil {
				return
			}
		}
	}))
	defer server.Close()

	config := DefaultConfig()
	config.RouterConfig.PingInterval = 10 * time.Millisecond
	config.RouterConfig.PongWait = 50 * time.Millisecond
	var reconnects, received atomic.Int64
	maxLoops := 0
	rc := fastReconnect()
	rc.OnReconnected = func(int) {
		// The previous loops have ended before this one is reported, so at
		// most one of each kind may be alive here.
		if reconnects.Add(1)%10 == 0 {
			maxLoops = max(maxLoops, goroutinesIn("(*Router).writeLoop"))
		}
	}
	client := NewClientWithReconnect("ws"+strings.TrimPrefix(server.URL, "http"), config, rc)
	client.Subscribe(websocket.TextMessage, func(int, []byte) { received.Add(1) })

	stop, sender := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(sender)
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				client.Send(websocket.TextMessage, []byte("x"))
			}
		}
	}()

	deadline := time.Now().Add(60 * time.Second)
	for reconnects.Load() < wantReconnects {
		if time.Now().After(deadline) {
			t.Fatalf("only %d reconnects", reconnects.Load())
		}
		time.Sleep(time.Millisecond)
	}
	close(stop)
	<-sender
	client.Close()
	server.Close()

	if maxLoops > 1 {
		t.Errorf("%d write loops were alive at once", maxLoops)
	}
	waitFor(t, "all goroutines are gone", func() bool { return runtime.NumGoroutine() <= before })
	t.Logf("reconnects=%d received=%d refused=%d delayed=%d stalled=%d closed=%d cut=%d goroutines=%d->%d",
		reconnects.Load(), received.Load(), refused.Load(), delayed.Load(), stalled.Load(), closed.Load(), cut.Load(),
		before, runtime.NumGoroutine())
}
