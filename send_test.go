package websocket

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestSendAfterCloseReturnsFalse(t *testing.T) {
	client := NewClient("ws://127.0.0.1:1", DefaultConfig())
	client.Close()
	if client.Send(websocket.TextMessage, []byte("late")) {
		t.Error("Send accepted a message after Close")
	}
}

func TestSendDuringClose(t *testing.T) {
	for i := 0; i < 200; i++ {
		client := NewClient("ws://127.0.0.1:1", DefaultConfig())
		var wg sync.WaitGroup
		start := make(chan struct{})
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for n := 0; n < 50; n++ {
					client.Send(websocket.TextMessage, []byte("x"))
				}
			}()
		}
		close(start)
		client.Close()
		wg.Wait()
	}
}

func TestInvalidMessageIsRefusedAndSendingContinues(t *testing.T) {
	server := newConnServer(t)
	client := NewClient(server.url, DefaultConfig())
	defer client.Close()
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	conn := server.accept(t)

	if client.Send(99, []byte("x")) {
		t.Error("Send accepted an unknown message type")
	}
	if client.Send(websocket.PingMessage, make([]byte, 126)) {
		t.Error("Send accepted an oversized control frame")
	}
	client.Send(websocket.TextMessage, []byte("ok"))
	_ = conn.SetReadDeadline(time.Now().Add(testTimeout))
	if _, data, err := conn.ReadMessage(); err != nil || string(data) != "ok" {
		t.Fatalf("got %q, %v", data, err)
	}
}

// A server closes the connection when a message is over its limit. That message
// must not be sent again and again while the ones behind it wait.
func TestRefusedMessageDoesNotBlockTheQueue(t *testing.T) {
	cs := newConnServer(t)
	got := make(chan string, 100)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case conn := <-cs.conns:
				go func() {
					defer conn.Close()
					conn.SetReadLimit(1 << 16)
					for {
						_, data, err := conn.ReadMessage()
						if err != nil {
							break
						}
						got <- string(data)
					}
					// Keep reading, so that the client sees the close frame.
					_ = conn.UnderlyingConn().SetReadDeadline(time.Now().Add(testTimeout))
					_, _ = io.Copy(io.Discard, conn.UnderlyingConn())
				}()
			}
		}
	}()

	client := NewClientWithReconnect(cs.url, DefaultConfig(), fastReconnect())
	defer client.Close()
	client.Send(websocket.BinaryMessage, make([]byte, 8<<20))
	want := []string{"1", "2", "3", "4", "5"}
	for _, m := range want {
		client.Send(websocket.TextMessage, []byte(m))
	}
	// The first small messages may be lost with the connection, the last may not.
	for receive(t, got, "the messages behind the refused one") != "5" {
	}
}

// A server that restarts says so in the close frame. However often it does, the
// message that was being written stays.
func TestRestartsDoNotLoseTheUnsentMessage(t *testing.T) {
	for _, tt := range []struct {
		name        string
		code        int
		messageType int
		want        bool // still kept after a second close
	}{
		{"restart", websocket.CloseServiceRestart, websocket.TextMessage, true},
		{"going away", websocket.CloseGoingAway, websocket.BinaryMessage, true},
		{"too big", websocket.CloseMessageTooBig, websocket.TextMessage, false},
		{"ping", websocket.CloseServiceRestart, websocket.PingMessage, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cs := newConnServer(t)
			r := NewRouter(RouterConfig{SendQueueSize: 1})
			defer r.Close()
			r.unsent = &sendMessage{messageType: tt.messageType, data: []byte("m")}
			for range 2 {
				conn, _, err := websocket.DefaultDialer.Dial(cs.url, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				peer := cs.accept(t)
				if err := peer.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(tt.code, ""), time.Now().Add(testTimeout)); err != nil {
					t.Fatal(err)
				}
				// The read loop answers the close; only then does the write loop run.
				s := newSession(conn)
				r.readLoop(s)
				s.done = make(chan struct{})
				if r.unsent != nil {
					r.writeLoop(s)
				}
			}
			if got := r.unsent != nil; got != tt.want {
				t.Errorf("kept = %v, want %v", got, tt.want)
			}
		})
	}
}
