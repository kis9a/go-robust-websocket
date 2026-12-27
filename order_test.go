package websocket

import (
	"fmt"
	"testing"

	"github.com/gorilla/websocket"
)

// The order must hold within a connection and across a reconnect.
func TestOrderedDispatch(t *testing.T) {
	server := newConnServer(t)
	config := DefaultConfig()
	config.RouterConfig.OrderedDispatch = true
	client := NewClientWithReconnect(server.url, config, fastReconnect())
	defer client.Close()

	const perConn = 500
	var got []string // no lock: the race detector checks that calls never overlap
	halfway, done := make(chan struct{}), make(chan struct{})
	client.Subscribe(websocket.TextMessage, func(_ int, data []byte) {
		got = append(got, string(data))
		switch len(got) {
		case perConn:
			close(halfway)
		case 2 * perConn:
			close(done)
		}
	})

	send := func(conn *websocket.Conn, from int) {
		for i := from; i < from+perConn; i++ {
			if err := conn.WriteMessage(websocket.TextMessage, []byte(fmt.Sprint(i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	first := server.accept(t)
	send(first, 0)
	receive(t, halfway, "the first half")
	first.Close()
	send(server.accept(t), perConn)
	receive(t, done, "the second half")

	for i, data := range got {
		if data != fmt.Sprint(i) {
			t.Fatalf("message %d was delivered as %s", i, data)
		}
	}
}
