# go-robust-websocket

[![Go Version](https://img.shields.io/badge/go-1.24.2-blue.svg)](https://golang.org/dl/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A WebSocket client library for Go that reconnects when the connection is lost, routes messages to handlers, and queues outgoing messages. Built on top of [gorilla/websocket](https://github.com/gorilla/websocket).

## Features

- **Automatic Reconnection**: A dropped or unresponsive connection is detected and replaced, with exponential backoff and jitter
- **Message Routing**: Multiple handlers for text and binary messages, run concurrently or in order
- **Send Queue**: `Send()` never blocks; the queue size is configurable
- **Connection Health Monitoring**: Ping/pong detects peers that stopped answering
- **Safe for Concurrent Use**: Client methods can be called from multiple goroutines
- **Cleanup**: `Close()` stops all goroutines the client started
- **Defaults**: `DefaultConfig()` and `DefaultReconnectConfig()` work without further settings

[What is tested](#what-is-tested) lists the test behind each of these, and what is not covered.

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

The client connects in the background. The first attempt also waits for `InitialDelay`; call `Connect(ctx)` to connect right away.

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

This client does not reconnect by itself. When the connection is lost, `IsConnected()` becomes `false` and you can call `Connect` again.

### Message Routing

Each message type can have multiple handlers. Only text and binary messages reach handlers; control frames are handled internally:

```go
// Subscribe to text messages
client.Subscribe(websocket.TextMessage, func(messageType int, data []byte) {
    fmt.Printf("Handler 1: %s\n", string(data))
})

// Add another handler for the same message type
client.Subscribe(websocket.TextMessage, func(messageType int, data []byte) {
    log.Printf("Handler 2: %d bytes", len(data))
})

// Subscribe to binary messages
client.Subscribe(websocket.BinaryMessage, func(messageType int, data []byte) {
    fmt.Printf("Received %d bytes\n", len(data))
})
```

**Order of messages:** By default every handler call runs in its own goroutine, so handlers can see messages **out of order**. If order matters, for example when applying order book updates, turn on `OrderedDispatch`:

```go
config := ws.DefaultConfig()
config.RouterConfig.OrderedDispatch = true
```

Handlers then run one at a time, in the order the messages arrived. The next message is not read until they return, so keep them short, and do not call `Connect` or `Close` inside them.

**Unsubscribing:**

```go
// Unsubscribe all handlers for a message type
client.UnsubscribeAll(websocket.TextMessage)

// Unsubscribe specific handler (pass the same variable; writing a method value
// such as obj.Handle twice creates two different functions)
handler := func(messageType int, data []byte) { /* ... */ }
client.Subscribe(websocket.TextMessage, handler)
client.Unsubscribe(websocket.TextMessage, handler)
```

### Sending Messages

Messages are queued and sent asynchronously:

```go
// Send returns false if the queue is full, the client is closed,
// or the message is invalid (non-blocking)
success := client.Send(websocket.TextMessage, []byte("Hello!"))
if !success {
    log.Println("Message was not queued")
}

// Send binary data
data := []byte{0x01, 0x02, 0x03}
client.Send(websocket.BinaryMessage, data)
```

Messages sent while disconnected stay in the queue and are sent, in order, after the next connection; `Close()` discards what is still queued.

Messages sent before a loss is noticed can be lost. When the server closes the connection, that is what was sent until the client saw the close: a few messages normally, hundreds or more in a fast burst. When it vanishes silently it is everything sent until `PongWait` runs out (60 seconds by default). A message that the server refuses by closing the connection, for example because it is too big, is tried on one more connection and then dropped.

The queue is sent before anything you send from `OnReconnected`. If your server wants a login or a subscription first, do not call `Send` for other messages until that is done.

`true` means queued, not delivered. If you need to know that the server received a message, use an acknowledgement in your own protocol. If old messages must not be sent late, put a timestamp in them and check it on the server.

### Connection State Management

```go
// Check if connected
if client.IsConnected() {
    fmt.Println("Connected to:", client.URL())
}

// Drop the connection and start reconnecting (if auto-reconnect is enabled).
// Lost connections are detected without calling this.
client.HandleDisconnect()
```

`Close()` waits for running handlers and callbacks. Calling it directly inside one of them deadlocks; use `go client.Close()` there. A closed client cannot be used again.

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
    HandshakeTimeout: 10 * time.Second,  // WebSocket handshake timeout (0 = no limit)
    ReadBufferSize:   4096,               // Read buffer size in bytes
    WriteBufferSize:  4096,               // Write buffer size in bytes
    RouterConfig:     routerConfig,       // Router configuration (see below)
}
```

**Defaults** (via `DefaultConfig()`):
- HandshakeTimeout: 10 seconds
- ReadBufferSize: 1024 bytes
- WriteBufferSize: 1024 bytes. A ping cannot go out while a frame of this size is being written, so do not raise it to megabytes on a slow line

### Router Configuration

```go
routerConfig := ws.RouterConfig{
    SendQueueSize: 256,                   // Send queue buffer size
    PingInterval:  54 * time.Second,      // Interval between ping messages
    PongWait:      60 * time.Second,      // Longest silence before reconnecting
    // OrderedDispatch: true,             // Run handlers in message order
}
```

`PongWait` must be longer than `PingInterval`, or quiet connections are dropped. With `PingInterval: 0` there are no pings, and a peer that vanishes silently is not detected.

**Defaults** (via `DefaultRouterConfig()`):
- SendQueueSize: 256 messages
- PingInterval: 54 seconds
- PongWait: 60 seconds
- OrderedDispatch: false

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
- Attempt 5: ~16s
- Attempt 6+: 22.5s to 30s (capped at MaxDelay)

The count starts again once a connection has lasted longer than the wait before it. A server that accepts connections and closes them at once therefore counts as failing: the delay grows, and `MaxRetries` applies. With `MaxRetries: 1`, one connection that is lost that early is enough to give up, so use 2 or more. Delays that are 0 and a `Multiplier` below 1 are replaced by the defaults. After `OnReconnectFailed`, the client stays disconnected until you call `Connect` or `HandleDisconnect`.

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

### What is tested

| Behavior | Test |
|----------|------|
| Reconnects when the server drops the connection | `TestServerDropStartsReconnect` |
| Reconnects when the server stops answering or reading | `TestStalledServerStartsReconnect`, `TestBlockedWriteStartsReconnect` |
| Backoff, jitter and retry limit | `TestReconnectConfig_CalculateBackoff`, `TestReconnectWithJitter`, `TestMaxRetriesEnforcement` |
| 300 reconnects against a server that refuses, delays, stalls and drops at random leave no goroutines behind | `TestStressReconnect` |
| Messages queued while disconnected are sent in order | `TestMessagesQueuedWhileDisconnectedAreSentAfterReconnect` |
| `OrderedDispatch` keeps the order, also across a reconnect | `TestOrderedDispatch` |
| Concurrent use of the client methods (with `-race`) | `TestConcurrentUse`, `TestSendDuringClose` |
| Cancelling `Connect` leaves no connection; `Close` interrupts a handshake | `TestCancelledConnectLeavesNoConnection`, `TestCloseDoesNotWaitForPendingHandshake` |

Not covered: all tests run against local servers over plain `ws://`. There are no tests for TLS, for real network failures, or for running over days, and there are no benchmarks.

## API Reference

### Client Methods

| Method | Description |
|--------|-------------|
| `NewClient(url, config)` | Create a new client without auto-reconnect |
| `NewClientWithReconnect(url, config, reconnectConfig)` | Create a client with auto-reconnect |
| `Connect(ctx)` | Connect now, replacing the current connection |
| `Close()` | Send a close frame, disconnect and stop all goroutines |
| `Subscribe(messageType, handler)` | Register a message handler |
| `Unsubscribe(messageType, handler)` | Remove a specific handler |
| `UnsubscribeAll(messageType)` | Remove all handlers for a message type |
| `Send(messageType, data)` | Queue a message for sending |
| `IsConnected()` | Check if currently connected |
| `URL()` | Get the WebSocket URL |
| `HandleDisconnect()` | Drop the connection and reconnect if auto-reconnect is enabled |

### Error Types

- `ErrMaxRetriesExceeded`: Passed to `OnReconnectFailed` when `MaxRetries` is reached
- `ErrReconnectStopped`: Wrapped in the error that `Connect` returns after `Close()`; check with `errors.Is`

## Architecture

The library has three main components:

1. **Client**: Manages the WebSocket connection lifecycle, reconnection logic, and coordinates the router
2. **Router**: Handles message dispatching to subscribers and manages the send queue. Each connection gets its own read, write and ping loop; when one fails, all three stop and one reconnect starts
3. **ReconnectConfig**: Implements exponential backoff strategy with jitter

### Key Design Decisions

- **Non-blocking Sends**: The `Send()` method never blocks. If the queue is full, it returns `false` immediately
- **Concurrent Handler Execution**: Each handler call runs in its own goroutine unless `OrderedDispatch` is set. The number of goroutines is not limited, so slow handlers can pile up
- **Cancellation**: `Connect` stops when its context is done, and `Close` interrupts dialing and backoff
- **Thread Safety**: All `Client` methods are safe for concurrent use from multiple goroutines

## License

[MIT License](LICENSE)

## Contributing

Contributions are welcome! Please feel free to submit issues or pull requests.

## Acknowledgments

Built on top of the excellent [gorilla/websocket](https://github.com/gorilla/websocket) library.
