package websocket

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestDefaultReconnectConfig(t *testing.T) {
	config := DefaultReconnectConfig()

	tests := []struct {
		name string
		got  interface{}
		want interface{}
	}{
		{"InitialDelay", config.InitialDelay, 1 * time.Second},
		{"MaxDelay", config.MaxDelay, 30 * time.Second},
		{"Multiplier", config.Multiplier, 2.0},
		{"MaxRetries", config.MaxRetries, 0},
	}

	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("%s: got %v, want %v", tt.name, tt.got, tt.want)
		}
	}
}

func TestReconnectConfig_CalculateBackoff(t *testing.T) {
	config := ReconnectConfig{
		InitialDelay: 1 * time.Second,
		MaxDelay:     30 * time.Second,
		Multiplier:   2.0,
	}

	tests := []struct {
		attempt     int
		minExpected time.Duration
		maxExpected time.Duration
	}{
		{0, 750 * time.Millisecond, 1250 * time.Millisecond},     // 1s ± 25%
		{1, 1500 * time.Millisecond, 2500 * time.Millisecond},    // 2s ± 25%
		{2, 3 * time.Second, 5 * time.Second},                    // 4s ± 25%
		{3, 6 * time.Second, 10 * time.Second},                   // 8s ± 25%
		{4, 12 * time.Second, 20 * time.Second},                  // 16s ± 25%
		{5, 22500 * time.Millisecond, 37500 * time.Millisecond},  // 30s (capped) ± 25%
		{10, 22500 * time.Millisecond, 37500 * time.Millisecond}, // 30s (capped) ± 25%
	}

	for _, tt := range tests {
		delay := config.calculateBackoff(tt.attempt)
		if delay < tt.minExpected || delay > tt.maxExpected {
			t.Errorf("Attempt %d: expected delay between %v and %v, got %v",
				tt.attempt, tt.minExpected, tt.maxExpected, delay)
		}
	}
}

func TestReconnectConfig_ShouldRetry(t *testing.T) {
	tests := []struct {
		name       string
		maxRetries int
		attempt    int
		expected   bool
	}{
		{"Infinite retries - attempt 0", 0, 0, true},
		{"Infinite retries - attempt 100", 0, 100, true},
		{"Max 3 retries - attempt 0", 3, 0, true},
		{"Max 3 retries - attempt 2", 3, 2, true},
		{"Max 3 retries - attempt 3", 3, 3, false},
		{"Max 3 retries - attempt 5", 3, 5, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := ReconnectConfig{
				MaxRetries: tt.maxRetries,
			}
			result := config.shouldRetry(tt.attempt)
			if result != tt.expected {
				t.Errorf("Expected shouldRetry to return %v, got %v", tt.expected, result)
			}
		})
	}
}

func TestReconnectCallbacks(t *testing.T) {
	var reconnectingCalled int32
	var reconnectedCalled int32
	var reconnectFailedCalled int32
	var lastAttempt int
	var lastDelay time.Duration

	config := DefaultReconnectConfig()
	config.InitialDelay = 10 * time.Millisecond
	config.MaxDelay = 100 * time.Millisecond
	config.MaxRetries = 3

	config.OnReconnecting = func(attempt int, delay time.Duration) {
		atomic.AddInt32(&reconnectingCalled, 1)
		lastAttempt = attempt
		lastDelay = delay
	}

	config.OnReconnected = func(attempt int) {
		atomic.AddInt32(&reconnectedCalled, 1)
	}

	config.OnReconnectFailed = func(err error) {
		atomic.AddInt32(&reconnectFailedCalled, 1)
	}

	// Create a server that always refuses connections
	client := NewClientWithReconnect("ws://localhost:65535/ws", DefaultConfig(), config)
	defer client.Close()

	// Wait for reconnection attempts to complete
	time.Sleep(500 * time.Millisecond)

	if atomic.LoadInt32(&reconnectingCalled) == 0 {
		t.Error("OnReconnecting callback was not called")
	}

	if atomic.LoadInt32(&reconnectFailedCalled) == 0 {
		t.Error("OnReconnectFailed callback was not called")
	}

	if atomic.LoadInt32(&reconnectedCalled) != 0 {
		t.Error("OnReconnected callback should not be called when connection fails")
	}

	if lastAttempt == 0 {
		t.Error("lastAttempt should be non-zero")
	}

	if lastDelay == 0 {
		t.Error("lastDelay should be non-zero")
	}
}

func TestAutoReconnectOnConnectionLoss(t *testing.T) {
	var serverCloseConn atomic.Value
	var connectionCount int32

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
		atomic.AddInt32(&connectionCount, 1)
		serverCloseConn.Store(conn)

		// Keep connection alive briefly
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				break
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	var reconnectedCalled int32
	config := DefaultReconnectConfig()
	config.InitialDelay = 50 * time.Millisecond
	config.MaxDelay = 200 * time.Millisecond
	config.OnReconnected = func(attempt int) {
		atomic.AddInt32(&reconnectedCalled, 1)
	}

	client := NewClientWithReconnect(wsURL, DefaultConfig(), config)
	defer client.Close()

	// Initial connection
	ctx := context.Background()
	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}

	if !client.IsConnected() {
		t.Error("Client should be connected")
	}

	// Simulate connection loss by closing server-side connection
	time.Sleep(100 * time.Millisecond)
	if conn := serverCloseConn.Load(); conn != nil {
		conn.(*websocket.Conn).Close()
	}

	// Trigger disconnect handling
	client.HandleDisconnect()

	// Wait for reconnection
	time.Sleep(500 * time.Millisecond)

	if atomic.LoadInt32(&connectionCount) < 2 {
		t.Errorf("Expected at least 2 connections, got %d", atomic.LoadInt32(&connectionCount))
	}

	if atomic.LoadInt32(&reconnectedCalled) == 0 {
		t.Error("OnReconnected callback should be called after successful reconnection")
	}
}

func TestGracefulCloseStopsReconnection(t *testing.T) {
	var reconnectingCalled int32
	var mu sync.Mutex
	var attemptsDuringClose int

	config := DefaultReconnectConfig()
	config.InitialDelay = 10 * time.Millisecond
	config.MaxDelay = 50 * time.Millisecond
	config.OnReconnecting = func(attempt int, delay time.Duration) {
		atomic.AddInt32(&reconnectingCalled, 1)
		mu.Lock()
		attemptsDuringClose = attempt
		mu.Unlock()
	}

	// Use unreachable address to ensure continuous reconnection attempts
	client := NewClientWithReconnect("ws://localhost:65534/ws", DefaultConfig(), config)

	// Let it try to reconnect a few times
	time.Sleep(200 * time.Millisecond)

	mu.Lock()
	attemptsBeforeClose := attemptsDuringClose
	mu.Unlock()

	// Close the client
	err := client.Close()
	if err == nil {
		t.Log("Close returned nil (expected for non-connected client)")
	}

	// Wait a bit and verify no more reconnection attempts
	time.Sleep(200 * time.Millisecond)

	mu.Lock()
	attemptsAfterClose := attemptsDuringClose
	mu.Unlock()

	if attemptsBeforeClose == 0 {
		t.Error("Expected some reconnection attempts before close")
	}

	if attemptsAfterClose > attemptsBeforeClose {
		t.Error("Reconnection attempts should stop after Close()")
	}
}

func TestMaxRetriesEnforcement(t *testing.T) {
	var failedCalled int32
	var reconnectingCount int32

	config := DefaultReconnectConfig()
	config.InitialDelay = 10 * time.Millisecond
	config.MaxDelay = 50 * time.Millisecond
	config.MaxRetries = 3
	config.OnReconnecting = func(attempt int, delay time.Duration) {
		atomic.AddInt32(&reconnectingCount, 1)
	}
	config.OnReconnectFailed = func(err error) {
		atomic.AddInt32(&failedCalled, 1)
		if err != ErrMaxRetriesExceeded {
			t.Errorf("Expected ErrMaxRetriesExceeded, got %v", err)
		}
	}

	// Use unreachable address
	client := NewClientWithReconnect("ws://localhost:65533/ws", DefaultConfig(), config)
	defer client.Close()

	// Wait for all retry attempts to complete
	time.Sleep(500 * time.Millisecond)

	if atomic.LoadInt32(&reconnectingCount) != 3 {
		t.Errorf("Expected exactly 3 reconnection attempts, got %d", atomic.LoadInt32(&reconnectingCount))
	}

	if atomic.LoadInt32(&failedCalled) != 1 {
		t.Errorf("Expected OnReconnectFailed to be called once, got %d", atomic.LoadInt32(&failedCalled))
	}
}

func TestReconnectWithJitter(t *testing.T) {
	config := ReconnectConfig{
		InitialDelay: 1 * time.Second,
		MaxDelay:     30 * time.Second,
		Multiplier:   2.0,
	}

	// Run multiple times to ensure jitter varies
	delays := make([]time.Duration, 10)
	for i := 0; i < 10; i++ {
		delays[i] = config.calculateBackoff(0)
	}

	// Check that not all delays are identical (jitter should vary)
	allSame := true
	for i := 1; i < len(delays); i++ {
		if delays[i] != delays[0] {
			allSame = false
			break
		}
	}

	if allSame {
		t.Error("Expected jitter to produce varying delays, but all were identical")
	}

	// Verify delays are within expected range (1s ± 25%)
	for i, delay := range delays {
		if delay < 750*time.Millisecond || delay > 1250*time.Millisecond {
			t.Errorf("Delay %d out of expected range: %v", i, delay)
		}
	}
}
