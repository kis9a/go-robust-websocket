package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	ws "github.com/kis9a/go-robust-websocket"
)

func main() {
	fmt.Println("=== go-robust-websocket Comprehensive Example ===")

	// 1. CONFIGURATION
	config := ws.DefaultConfig()
	config.HandshakeTimeout = 10 * time.Second
	config.ReadBufferSize = 4096
	config.WriteBufferSize = 4096
	config.RouterConfig.SendQueueSize = 256
	config.RouterConfig.PingInterval = 30 * time.Second
	config.RouterConfig.PongWait = 60 * time.Second

	// 2. RECONNECT CONFIGURATION
	reconnectConfig := ws.DefaultReconnectConfig()
	reconnectConfig.InitialDelay = 1 * time.Second
	reconnectConfig.MaxDelay = 30 * time.Second
	reconnectConfig.Multiplier = 2.0
	reconnectConfig.MaxRetries = 0 // 0 = infinite retries

	reconnectConfig.OnReconnecting = func(attempt int, delay time.Duration) {
		fmt.Printf("[RECONNECT] Attempt %d - waiting %v before retry\n", attempt, delay)
	}
	reconnectConfig.OnReconnected = func(attempt int) {
		fmt.Printf("[RECONNECT] Successfully reconnected after %d attempts\n", attempt)
	}
	reconnectConfig.OnReconnectFailed = func(err error) {
		fmt.Printf("[RECONNECT] Failed to reconnect: %v\n", err)
	}

	// 3. CLIENT CREATION
	wsURL := "wss://ws.postman-echo.com/raw"
	client := ws.NewClientWithReconnect(wsURL, config, reconnectConfig)
	fmt.Printf("Created WebSocket client for %s\n", wsURL)

	// 4. MESSAGE ROUTING
	var messageMu sync.Mutex
	receivedMessages := make([]string, 0)

	client.Subscribe(websocket.TextMessage, func(messageType int, data []byte) {
		message := string(data)
		messageMu.Lock()
		receivedMessages = append(receivedMessages, message)
		messageMu.Unlock()

		fmt.Printf("[TEXT] Received: %s\n", message)
	})

	client.Subscribe(websocket.BinaryMessage, func(messageType int, data []byte) {
		fmt.Printf("[BINARY] Received %d bytes\n", len(data))
	})

	// Multiple handlers for same message type
	client.Subscribe(websocket.TextMessage, func(messageType int, data []byte) {
		log.Printf("[LOGGER] Text message: %s", string(data))
	})

	// 5. INITIAL CONNECTION
	fmt.Println("\nWaiting for initial connection...")
	time.Sleep(3 * time.Second)

	if !client.IsConnected() {
		fmt.Println("Warning: Initial connection not yet established, but auto-reconnect is active")
	} else {
		fmt.Println("Successfully connected to WebSocket server")
	}

	// 6. SENDING MESSAGES
	fmt.Println("\n=== Sending Test Messages ===")

	testMessages := []string{
		"Hello, WebSocket!",
		"This is a test message",
		"Auto-reconnect is enabled",
		"Message routing is active",
		"Final test message",
	}

	for i, msg := range testMessages {
		success := client.Send(websocket.TextMessage, []byte(msg))
		if success {
			fmt.Printf("[SEND %d] Queued: %s\n", i+1, msg)
		} else {
			fmt.Printf("[SEND %d] Failed to queue (queue full): %s\n", i+1, msg)
		}
		time.Sleep(500 * time.Millisecond)
	}

	// 7. SEND QUEUE DEMO
	fmt.Println("\n=== Send Queue Demo ===")
	sentCount := 0
	for i := 0; i < 10; i++ {
		msg := fmt.Sprintf("Queue test message %d", i)
		if client.Send(websocket.TextMessage, []byte(msg)) {
			sentCount++
		}
	}
	fmt.Printf("Successfully queued %d/10 messages\n", sentCount)

	time.Sleep(2 * time.Second)

	// 8. RECEIVED MESSAGES SUMMARY
	messageMu.Lock()
	fmt.Printf("\n=== Received Messages Summary ===\n")
	fmt.Printf("Total messages received: %d\n", len(receivedMessages))
	for i, msg := range receivedMessages {
		fmt.Printf("  [%d] %s\n", i+1, msg)
	}
	messageMu.Unlock()

	// 9. GRACEFUL SHUTDOWN
	fmt.Println("\n=== Ready - Press Ctrl+C to shutdown gracefully ===")

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	fmt.Println("\n=== Shutting Down Gracefully ===")

	if err := client.Close(); err != nil {
		fmt.Printf("Warning during close: %v\n", err)
	}

	fmt.Println("Client closed successfully")
	fmt.Println("=== Example Complete ===")
}
