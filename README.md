# go-robust-websocket

[![Go Version](https://img.shields.io/badge/go-1.24.2-blue.svg)](https://golang.org/dl/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A production-ready WebSocket client library for Go with automatic reconnection, message routing, and graceful error handling. Built on top of [gorilla/websocket](https://github.com/gorilla/websocket), this library provides a robust foundation for real-time applications that require reliable WebSocket connections.

## Features

- **Automatic Reconnection**: Exponential backoff with jitter for resilient connection recovery
- **Message Routing**: Subscribe multiple handlers to different message types with concurrent dispatch
- **Graceful Error Handling**: Context-based cancellation and proper resource cleanup
- **Send Queue Management**: Non-blocking send operations with configurable queue size
- **Connection Health Monitoring**: Built-in ping/pong mechanism to detect stale connections
- **Thread-Safe Operations**: All operations are safe for concurrent use
- **Zero Configuration**: Sensible defaults with full customization support
- **Production-Ready**: Tested and designed for high-reliability applications

## Installation

```bash
go get github.com/kis9a/go-robust-websocket
```

## Development

Common development tasks are available via Makefile:

```bash
# Show all available commands
make help

# Run tests
make test

# Run example
make run
```

## Quick Start

Here's a minimal example to get started:

```go
package main

import (
    "fmt"
    "time"

    "github.com/gorilla/websocket"
    ws "github.com/kis9a/go-robust-websocket"
)

func main() {
    // Create client with auto-reconnect
    config := ws.DefaultConfig()
    reconnectConfig := ws.DefaultReconnectConfig()

    client := ws.NewClientWithReconnect(
        "wss://echo.websocket.org",
        config,
        reconnectConfig,
    )

    // Subscribe to text messages
    client.Subscribe(websocket.TextMessage, func(messageType int, data []byte) {
        fmt.Printf("Received: %s\n", string(data))
    })

    // Wait for connection
    time.Sleep(2 * time.Second)

    // Send a message
    client.Send(websocket.TextMessage, []byte("Hello, WebSocket!"))

    // Keep running
    time.Sleep(5 * time.Second)

    // Cleanup
    client.Close()
}
```

## Usage Guide

### Creating a Client

**Option 1: With Automatic Reconnection (Recommended)**

```go
config := ws.DefaultConfig()
reconnectConfig := ws.DefaultReconnectConfig()

// Customize reconnection behavior
reconnectConfig.OnReconnecting = func(attempt int, delay time.Duration) {
    fmt.Printf("Reconnecting (attempt %d) after %v\n", attempt, delay)
}
reconnectConfig.OnReconnected = func(attempt int) {
    fmt.Printf("Reconnected successfully\n")
}

client := ws.NewClientWithReconnect(url, config, reconnectConfig)
```

**Option 2: Manual Connection Management**

```go
config := ws.DefaultConfig()
client := ws.NewClient(url, config)

// Manually connect with context
ctx := context.Background()
if err := client.Connect(ctx); err != nil {
    log.Fatalf("Failed to connect: %v", err)
}
defer client.Close()
```

### Message Routing

The library provides a powerful message routing system that allows multiple handlers per message type:

```go
// Subscribe to text messages
client.Subscribe(websocket.TextMessage, func(messageType int, data []byte) {
    fmt.Printf("Handler 1: %s\n", string(data))
})

// Add another handler for the same message type
client.Subscribe(websocket.TextMessage, func(messageType int, data []byte) {
    // Log to monitoring system
    metrics.RecordMessage(string(data))
})

// Subscribe to binary messages
client.Subscribe(websocket.BinaryMessage, func(messageType int, data []byte) {
    fmt.Printf("Received %d bytes\n", len(data))
})
```

**Unsubscribing:**

```go
// Unsubscribe all handlers for a message type
client.UnsubscribeAll(websocket.TextMessage)

// Unsubscribe specific handler (requires handler reference)
handler := func(messageType int, data []byte) { /* ... */ }
client.Subscribe(websocket.TextMessage, handler)
client.Unsubscribe(websocket.TextMessage, handler)
```

### Sending Messages

Messages are queued and sent asynchronously:

```go
// Send returns false if the queue is full (non-blocking)
success := client.Send(websocket.TextMessage, []byte("Hello!"))
if !success {
    log.Println("Send queue is full")
}

// Send binary data
data := []byte{0x01, 0x02, 0x03}
client.Send(websocket.BinaryMessage, data)
```

### Connection State Management

```go
// Check if connected
if client.IsConnected() {
    fmt.Println("Connected to:", client.URL())
}

// Manually trigger reconnection (if auto-reconnect is enabled)
client.HandleDisconnect()
```

## Examples

See the [`cmd/`](cmd/) directory for comprehensive examples:

- **[cmd/main.go](cmd/main.go)**: Full-featured demonstration including:
  - Client configuration
  - Auto-reconnection setup
  - Message routing with multiple handlers
  - Send queue management
  - Graceful shutdown

Run the example:

```bash
make run
```

## Configuration Options

### Client Configuration

```go
config := ws.Config{
    HandshakeTimeout: 10 * time.Second,  // WebSocket handshake timeout
    ReadBufferSize:   4096,               // Read buffer size in bytes
    WriteBufferSize:  4096,               // Write buffer size in bytes
    RouterConfig:     routerConfig,       // Router configuration (see below)
}
```

**Defaults** (via `DefaultConfig()`):
- HandshakeTimeout: 10 seconds
- ReadBufferSize: 1024 bytes
- WriteBufferSize: 1024 bytes

### Router Configuration

```go
routerConfig := ws.RouterConfig{
    SendQueueSize: 256,                   // Send queue buffer size
    PingInterval:  54 * time.Second,      // Interval between ping messages
    PongWait:      60 * time.Second,      // Time to wait for pong response
}
```

**Defaults** (via `DefaultRouterConfig()`):
- SendQueueSize: 256 messages
- PingInterval: 54 seconds
- PongWait: 60 seconds

### Reconnection Configuration

```go
reconnectConfig := ws.ReconnectConfig{
    InitialDelay:  1 * time.Second,       // Initial delay before first retry
    MaxDelay:      30 * time.Second,      // Maximum delay between retries
    Multiplier:    2.0,                   // Backoff multiplier
    MaxRetries:    0,                     // Max retries (0 = infinite)

    // Callbacks
    OnReconnecting:    func(attempt int, delay time.Duration) {},
    OnReconnected:     func(attempt int) {},
    OnReconnectFailed: func(err error) {},
}
```

**Defaults** (via `DefaultReconnectConfig()`):
- InitialDelay: 1 second
- MaxDelay: 30 seconds
- Multiplier: 2.0 (exponential backoff)
- MaxRetries: 0 (infinite retries)

**Backoff Behavior**: Exponential backoff with ±25% jitter to prevent thundering herd. For example, with default settings:
- Attempt 1: ~1s
- Attempt 2: ~2s
- Attempt 3: ~4s
- Attempt 4: ~8s
- Attempt 5+: ~30s (capped at MaxDelay)

## Testing

Run the test suite:

```bash
# Run all tests
make test

# Run tests with race detection
make test-race

# Run tests with verbose output
make test-verbose

# Run with coverage
make test-cover

# Run specific test
go test -v -run TestClient_Connect
```

See `make help` for all available commands.

The library includes comprehensive tests for:
- Client connection and disconnection
- Automatic reconnection with exponential backoff
- Message routing and handler management
- Concurrent operations
- Error handling

## API Reference

### Client Methods

| Method | Description |
|--------|-------------|
| `NewClient(url, config)` | Create a new client without auto-reconnect |
| `NewClientWithReconnect(url, config, reconnectConfig)` | Create a client with auto-reconnect |
| `Connect(ctx)` | Manually establish connection |
| `Close()` | Gracefully close connection and cleanup |
| `Subscribe(messageType, handler)` | Register a message handler |
| `Unsubscribe(messageType, handler)` | Remove a specific handler |
| `UnsubscribeAll(messageType)` | Remove all handlers for a message type |
| `Send(messageType, data)` | Queue a message for sending |
| `IsConnected()` | Check if currently connected |
| `URL()` | Get the WebSocket URL |
| `HandleDisconnect()` | Manually trigger reconnection |

### Error Types

- `ErrMaxRetriesExceeded`: Returned when maximum reconnection attempts reached
- `ErrReconnectStopped`: Returned when reconnection is stopped by `Close()`

## Architecture

The library follows a clean architecture with three main components:

1. **Client**: Manages the WebSocket connection lifecycle, reconnection logic, and coordinates the router
2. **Router**: Handles message dispatching to subscribers and manages the send queue
3. **ReconnectConfig**: Implements exponential backoff strategy with jitter for resilient reconnection

### Key Design Decisions

- **Non-blocking Sends**: The `Send()` method never blocks. If the queue is full, it returns `false` immediately
- **Concurrent Handler Execution**: All message handlers are invoked in separate goroutines for maximum throughput
- **Context-Based Cancellation**: All long-running operations respect context cancellation for graceful shutdown
- **Thread Safety**: All public methods are safe for concurrent use from multiple goroutines

## License

MIT License

## Contributing

Contributions are welcome! Please feel free to submit issues or pull requests.

## Acknowledgments

Built on top of the excellent [gorilla/websocket](https://github.com/gorilla/websocket) library.
