package websocket

import (
	"context"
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
