package websocket

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// createTestServer creates a test WebSocket server
func createTestServer(t *testing.T) *httptest.Server {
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

		// Keep connection alive and echo messages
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

	return server
}

func TestNewClient(t *testing.T) {
	url := "ws://localhost:8080/ws"
	config := DefaultConfig()
	client := NewClient(url, config)

	if client == nil {
		t.Fatal("NewClient returned nil")
	}

	if client.URL() != url {
		t.Errorf("Expected URL %s, got %s", url, client.URL())
	}

	if client.IsConnected() {
		t.Error("Client should not be connected initially")
	}
}

func TestDefaultConfig(t *testing.T) {
	config := DefaultConfig()

	tests := []struct {
		name string
		got  interface{}
		want interface{}
	}{
		{"HandshakeTimeout", config.HandshakeTimeout, 10 * time.Second},
		{"ReadBufferSize", config.ReadBufferSize, 1024},
		{"WriteBufferSize", config.WriteBufferSize, 1024},
	}

	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("%s: got %v, want %v", tt.name, tt.got, tt.want)
		}
	}
}

func TestClient_Connect(t *testing.T) {
	server := createTestServer(t)
	defer server.Close()

	// Convert http:// to ws://
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	client := NewClient(wsURL, DefaultConfig())
	ctx := context.Background()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}

	if !client.IsConnected() {
		t.Error("Client should be connected")
	}

	// Clean up
	if err := client.Close(); err != nil {
		t.Errorf("Failed to close: %v", err)
	}
}

func TestClient_ConnectWithTimeout(t *testing.T) {
	// Use an unreachable address to test timeout
	client := NewClient("ws://localhost:99999/ws", DefaultConfig())
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := client.Connect(ctx)
	if err == nil {
		t.Error("Expected connection to fail with timeout")
	}

	if client.IsConnected() {
		t.Error("Client should not be connected after failed connection")
	}
}

func TestClient_ConnectAlreadyConnected(t *testing.T) {
	server := createTestServer(t)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	client := NewClient(wsURL, DefaultConfig())
	ctx := context.Background()

	// First connection
	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}

	// Second connection attempt - should succeed and replace old connection
	err = client.Connect(ctx)
	if err != nil {
		t.Errorf("Expected second connect to succeed, got error: %v", err)
	}

	if !client.IsConnected() {
		t.Error("Client should be connected after second connect")
	}

	// Clean up
	client.Close()
}

func TestClient_Close(t *testing.T) {
	server := createTestServer(t)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	client := NewClient(wsURL, DefaultConfig())
	ctx := context.Background()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}

	err = client.Close()
	if err != nil {
		t.Errorf("Failed to close: %v", err)
	}

	if client.IsConnected() {
		t.Error("Client should not be connected after close")
	}
}

func TestClient_CloseNotConnected(t *testing.T) {
	client := NewClient("ws://localhost:8080/ws", DefaultConfig())

	err := client.Close()
	if err != nil {
		t.Errorf("Expected no error when closing non-connected client (idempotent), got: %v", err)
	}
}

func TestClient_ContextCancellation(t *testing.T) {
	server := createTestServer(t)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	client := NewClient(wsURL, DefaultConfig())

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	err := client.Connect(ctx)
	if err == nil {
		t.Error("Expected error when connecting with cancelled context")
	}

	if client.IsConnected() {
		t.Error("Client should not be connected after cancelled context")
	}
}
