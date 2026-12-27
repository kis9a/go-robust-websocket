package websocket

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestNewRouter(t *testing.T) {
	config := DefaultRouterConfig()
	router := NewRouter(config)

	if router == nil {
		t.Fatal("NewRouter returned nil")
	}

	if router.sendQueueSize != config.SendQueueSize {
		t.Errorf("Expected sendQueueSize %d, got %d", config.SendQueueSize, router.sendQueueSize)
	}

	if router.pingInterval != config.PingInterval {
		t.Errorf("Expected pingInterval %v, got %v", config.PingInterval, router.pingInterval)
	}

	if router.pongWait != config.PongWait {
		t.Errorf("Expected pongWait %v, got %v", config.PongWait, router.pongWait)
	}

	// Clean up
	router.Close()
}

func TestDefaultRouterConfig(t *testing.T) {
	config := DefaultRouterConfig()

	tests := []struct {
		name string
		got  interface{}
		want interface{}
	}{
		{"SendQueueSize", config.SendQueueSize, 256},
		{"PingInterval", config.PingInterval, 54 * time.Second},
		{"PongWait", config.PongWait, 60 * time.Second},
	}

	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("%s: got %v, want %v", tt.name, tt.got, tt.want)
		}
	}
}

func TestRouter_Subscribe(t *testing.T) {
	tests := []struct {
		name          string
		handlerCount  int
		expectedCount int
	}{
		{"single handler", 1, 1},
		{"multiple handlers", 3, 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := NewRouter(DefaultRouterConfig())
			defer router.Close()

			for i := 0; i < tt.handlerCount; i++ {
				router.Subscribe(websocket.TextMessage, func(messageType int, data []byte) {})
			}

			router.handlersMu.RLock()
			handlers := router.handlers[websocket.TextMessage]
			router.handlersMu.RUnlock()

			if len(handlers) != tt.expectedCount {
				t.Errorf("Expected %d handlers, got %d", tt.expectedCount, len(handlers))
			}
		})
	}
}

func TestRouter_UnsubscribeAll(t *testing.T) {
	router := NewRouter(DefaultRouterConfig())
	defer router.Close()

	handler1 := func(messageType int, data []byte) {}
	handler2 := func(messageType int, data []byte) {}

	router.Subscribe(websocket.TextMessage, handler1)
	router.Subscribe(websocket.TextMessage, handler2)

	router.UnsubscribeAll(websocket.TextMessage)

	router.handlersMu.RLock()
	handlers := router.handlers[websocket.TextMessage]
	router.handlersMu.RUnlock()

	if handlers != nil {
		t.Errorf("Expected no handlers, got %d", len(handlers))
	}
}

func TestRouter_Dispatch(t *testing.T) {
	tests := []struct {
		name          string
		handlerCount  int
		testData      string
		shouldReceive bool
	}{
		{"no handlers", 0, "test", false},
		{"two handlers", 2, "test message", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := NewRouter(DefaultRouterConfig())
			defer router.Close()

			var wg sync.WaitGroup
			var callCounts []int32
			var receivedData []string

			for i := 0; i < tt.handlerCount; i++ {
				callCounts = append(callCounts, 0)
				receivedData = append(receivedData, "")
				idx := i
				handler := func(messageType int, data []byte) {
					defer wg.Done()
					atomic.AddInt32(&callCounts[idx], 1)
					receivedData[idx] = string(data)
				}
				router.Subscribe(websocket.TextMessage, handler)
			}

			if tt.handlerCount > 0 {
				wg.Add(tt.handlerCount)
			}
			router.dispatch(websocket.TextMessage, []byte(tt.testData))

			if tt.handlerCount > 0 {
				wg.Wait()

				for i := 0; i < tt.handlerCount; i++ {
					if atomic.LoadInt32(&callCounts[i]) != 1 {
						t.Errorf("Expected handler%d to be called once, got %d", i, callCounts[i])
					}
					if tt.shouldReceive && receivedData[i] != tt.testData {
						t.Errorf("Expected handler%d to receive '%s', got '%s'", i, tt.testData, receivedData[i])
					}
				}
			}
		})
	}
}

func TestRouter_Send(t *testing.T) {
	tests := []struct {
		name          string
		queueSize     int
		preFillCount  int
		expectSuccess bool
		verifyQueue   bool
	}{
		{"normal send", 256, 0, true, true},
		{"queue full", 2, 2, false, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := DefaultRouterConfig()
			config.SendQueueSize = tt.queueSize
			router := NewRouter(config)
			defer router.Close()

			for i := 0; i < tt.preFillCount; i++ {
				router.Send(websocket.TextMessage, []byte("prefill"))
			}

			success := router.Send(websocket.TextMessage, []byte("test"))
			if success != tt.expectSuccess {
				t.Errorf("Expected success=%v, got %v", tt.expectSuccess, success)
			}

			if tt.verifyQueue {
				select {
				case msg := <-router.sendQueue:
					if msg.messageType != websocket.TextMessage {
						t.Errorf("Expected message type %d, got %d", websocket.TextMessage, msg.messageType)
					}
					if string(msg.data) != "test" {
						t.Errorf("Expected message data 'test', got '%s'", string(msg.data))
					}
				case <-time.After(100 * time.Millisecond):
					t.Error("Message not received in queue")
				}
			}
		})
	}
}

func TestRouter_Close(t *testing.T) {
	router := NewRouter(DefaultRouterConfig())

	handler := func(messageType int, data []byte) {}
	router.Subscribe(websocket.TextMessage, handler)
	router.Subscribe(websocket.BinaryMessage, handler)

	router.Close()

	// Verify all handlers are cleared
	router.handlersMu.RLock()
	handlersCount := len(router.handlers)
	router.handlersMu.RUnlock()

	if handlersCount != 0 {
		t.Errorf("Expected 0 handlers after close, got %d", handlersCount)
	}

	// Verify send queue is closed
	_, ok := <-router.sendQueue
	if ok {
		t.Error("Expected send queue to be closed")
	}
}

func TestRouter_IntegrationWithWebSocket(t *testing.T) {
	// Create test server
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Logf("Failed to upgrade connection: %v", err)
			return
		}
		defer conn.Close()

		// Send a test message to the client
		if err := conn.WriteMessage(websocket.TextMessage, []byte("hello from server")); err != nil {
			t.Logf("Failed to write message: %v", err)
			return
		}

		// Echo messages back
		for {
			messageType, message, err := conn.ReadMessage()
			if err != nil {
				break
			}
			if err := conn.WriteMessage(messageType, message); err != nil {
				break
			}
		}
	}))
	defer server.Close()

	// Create client and router
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	dialer := websocket.DefaultDialer
	conn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	router := NewRouter(DefaultRouterConfig())
	defer router.Close()

	router.SetConnection(conn)

	// Set up message handler
	var wg sync.WaitGroup
	var receivedMessages []string
	var mu sync.Mutex

	handler := func(messageType int, data []byte) {
		defer wg.Done()
		mu.Lock()
		receivedMessages = append(receivedMessages, string(data))
		mu.Unlock()
	}

	router.Subscribe(websocket.TextMessage, handler)

	// Start router. The server sends its first message right away.
	wg.Add(1)
	router.Start()
	time.Sleep(100 * time.Millisecond)

	// Send a message
	wg.Add(1)
	router.Send(websocket.TextMessage, []byte("hello from client"))

	// Wait for echo
	time.Sleep(100 * time.Millisecond)

	// Wait for handlers to complete
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()

	if len(receivedMessages) < 2 {
		t.Errorf("Expected at least 2 messages, got %d", len(receivedMessages))
	}

	if receivedMessages[0] != "hello from server" {
		t.Errorf("Expected first message 'hello from server', got '%s'", receivedMessages[0])
	}

	if len(receivedMessages) > 1 && receivedMessages[1] != "hello from client" {
		t.Errorf("Expected second message 'hello from client', got '%s'", receivedMessages[1])
	}
}

func TestRouter_GoroutineCleanup(t *testing.T) {
	// This test verifies that all goroutines are properly cleaned up
	router := NewRouter(DefaultRouterConfig())

	// Create a mock connection
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		// Keep connection alive briefly
		time.Sleep(200 * time.Millisecond)
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	dialer := websocket.DefaultDialer
	conn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}

	router.SetConnection(conn)
	router.Start()

	// Let it run briefly
	time.Sleep(100 * time.Millisecond)

	// Close and verify cleanup
	router.Close()

	// Give goroutines time to finish
	time.Sleep(100 * time.Millisecond)

	// If we get here without hanging, goroutines were cleaned up properly
}

func TestRouter_MultipleMessageTypes(t *testing.T) {
	router := NewRouter(DefaultRouterConfig())
	defer router.Close()

	tests := []struct {
		messageType int
		data        []byte
	}{
		{websocket.TextMessage, []byte("text")},
		{websocket.BinaryMessage, []byte{0x01, 0x02}},
	}

	callCounts := make(map[int]*int32)
	for _, tt := range tests {
		var count int32
		callCounts[tt.messageType] = &count
		router.Subscribe(tt.messageType, func(messageType int, data []byte) {
			atomic.AddInt32(callCounts[messageType], 1)
		})
	}

	for _, tt := range tests {
		router.dispatch(tt.messageType, tt.data)
		time.Sleep(50 * time.Millisecond)

		if atomic.LoadInt32(callCounts[tt.messageType]) != 1 {
			t.Errorf("Expected handler for type %d to be called once, got %d",
				tt.messageType, atomic.LoadInt32(callCounts[tt.messageType]))
		}
	}
}

func TestRouterUnsubscribe(t *testing.T) {
	router := NewRouter(DefaultRouterConfig())
	defer router.Close()

	// Both handlers come from the same function literal, so they share code
	// and differ only in what they captured.
	var mu sync.Mutex
	calls := map[string]int{}
	newHandler := func(name string) MessageHandler {
		return func(int, []byte) {
			mu.Lock()
			defer mu.Unlock()
			calls[name]++
		}
	}
	a, b := newHandler("a"), newHandler("b")
	router.Subscribe(websocket.TextMessage, a)
	router.Subscribe(websocket.TextMessage, b)
	router.Unsubscribe(websocket.TextMessage, b)

	router.dispatch(websocket.TextMessage, []byte("x"))
	router.wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if calls["a"] != 1 || calls["b"] != 0 {
		t.Errorf("calls = %v, want only a", calls)
	}
}
