package websocket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var (
	ErrMaxRetriesExceeded = errors.New("maximum reconnection retries exceeded")
	ErrReconnectStopped   = errors.New("reconnection stopped")
)

type Client struct {
	url              string
	conn             *websocket.Conn
	mu               sync.RWMutex  // guards conn and closed
	connecting       chan struct{} // holds one token while a connection is being opened
	ctx              context.Context
	cancel           context.CancelFunc
	config           Config
	reconnectConfig  *ReconnectConfig
	reconnectTrigger chan struct{}
	reconnectWg      sync.WaitGroup
	closed           bool
	closeOnce        sync.Once
	closeErr         error
	router           *Router
}

type Config struct {
	HandshakeTimeout time.Duration
	ReadBufferSize   int
	WriteBufferSize  int
	RouterConfig     RouterConfig
}

func DefaultConfig() Config {
	return Config{
		HandshakeTimeout: 10 * time.Second,
		ReadBufferSize:   1024,
		WriteBufferSize:  1024,
		RouterConfig:     DefaultRouterConfig(),
	}
}

func NewClient(url string, config Config) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	client := &Client{
		url:              url,
		ctx:              ctx,
		cancel:           cancel,
		config:           config,
		connecting:       make(chan struct{}, 1),
		reconnectTrigger: make(chan struct{}, 1),
		router:           NewRouter(config.RouterConfig),
	}
	client.router.onConnectionLost = client.connectionLost
	return client
}

// NewClientWithReconnect returns a client that connects in the background and
// reconnects whenever the connection is lost, until Close is called. The first
// attempt also waits for InitialDelay; call Connect to connect right away.
func NewClientWithReconnect(url string, config Config, reconnectConfig ReconnectConfig) *Client {
	client := NewClient(url, config)
	client.reconnectConfig = &reconnectConfig
	client.startReconnectionLoop()
	return client
}

// Connect opens a connection, replacing the current one if there is one. It
// returns an error that wraps ErrReconnectStopped once the client is closed.
func (c *Client) Connect(ctx context.Context) error {
	select {
	case c.connecting <- struct{}{}:
		defer func() { <-c.connecting }()
	case <-ctx.Done():
		return fmt.Errorf("connection cancelled: %w", ctx.Err())
	case <-c.ctx.Done():
		return errClosed()
	}

	dropped := c.dropConnection()
	err := c.open(ctx)
	if err != nil && dropped {
		// The old connection is gone, so auto-reconnect has to take over.
		c.triggerReconnect()
	}
	return err
}

// open dials and starts the loops. The caller must hold c.connecting.
func (c *Client) open(ctx context.Context) error {
	conn, err := c.dial(ctx)
	if err != nil {
		return err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		conn.Close()
		return errClosed()
	}
	c.conn = conn
	c.mu.Unlock()

	c.router.SetConnection(conn)
	c.router.Start()
	return nil
}

// dial gives up as soon as ctx is done or the client is closed, and leaves no
// connection behind when it does.
func (c *Client) dial(ctx context.Context) (*websocket.Conn, error) {
	dialCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(c.ctx, cancel)()

	// gorilla/websocket does not watch for cancellation while it waits for the
	// handshake response. Closing the network connection interrupts it.
	release := func() bool { return true }
	dialer := &websocket.Dialer{
		HandshakeTimeout: c.config.HandshakeTimeout,
		ReadBufferSize:   c.config.ReadBufferSize,
		WriteBufferSize:  c.config.WriteBufferSize,
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err == nil {
				release = context.AfterFunc(dialCtx, func() { conn.Close() })
			}
			return conn, err
		},
	}

	conn, _, err := dialer.DialContext(dialCtx, c.url, nil)
	if !release() && err == nil {
		// Cancelled just as the handshake finished.
		conn.Close()
		err = dialCtx.Err()
	}
	switch {
	case err == nil:
		return conn, nil
	case c.ctx.Err() != nil:
		return nil, errClosed()
	case ctx.Err() != nil:
		return nil, fmt.Errorf("connection cancelled: %w", ctx.Err())
	default:
		return nil, fmt.Errorf("failed to connect: %w", err)
	}
}

func errClosed() error {
	return fmt.Errorf("client is closed: %w", ErrReconnectStopped)
}

// Close sends a close frame, closes the connection and stops reconnecting.
// Messages still in the send queue are discarded. It waits for running handlers
// and callbacks, so calling it from inside one of them deadlocks; use
// "go client.Close()" there. A closed client cannot be used again.
func (c *Client) Close() error {
	c.closeOnce.Do(func() { c.closeErr = c.shutdown() })
	return c.closeErr
}

func (c *Client) shutdown() error {
	c.mu.Lock()
	c.closed = true
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()

	c.cancel()
	c.router.Shutdown()

	var err error
	if conn != nil {
		// sendQueue 停止後にコントロールフレームを直接送る
		closePayload := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
		err = conn.WriteControl(websocket.CloseMessage, closePayload, time.Now().Add(2*time.Second))
		conn.Close()
	}

	c.router.Wait()
	c.reconnectWg.Wait()

	if err != nil {
		return fmt.Errorf("failed to send close message: %w", err)
	}
	return nil
}

// dropConnection closes the current connection and reports whether there was one.
func (c *Client) dropConnection() bool {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()

	if conn == nil {
		return false
	}
	conn.Close()
	return true
}

// connectionLost runs when a connection failed on its own. A connection that
// was already dropped or replaced is ignored, so one loss starts one reconnect.
func (c *Client) connectionLost(conn *websocket.Conn) {
	c.mu.Lock()
	current := c.conn == conn
	if current {
		c.conn = nil
	}
	c.mu.Unlock()

	if current {
		c.triggerReconnect()
	}
}

// HandleDisconnect drops the current connection and, with auto-reconnect,
// starts reconnecting. Lost connections are detected without calling it.
func (c *Client) HandleDisconnect() {
	c.dropConnection()
	c.triggerReconnect()
}

// IsConnected reports whether there is a connection that is not known to be
// broken. A peer that vanished silently is noticed only after PongWait.
func (c *Client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn != nil
}

func (c *Client) URL() string {
	return c.url
}

func (c *Client) Subscribe(messageType int, handler MessageHandler) {
	c.router.Subscribe(messageType, handler)
}

// Unsubscribe removes a handler. Pass the same function value that was given to
// Subscribe; see Router.Unsubscribe.
func (c *Client) Unsubscribe(messageType int, handler MessageHandler) {
	c.router.Unsubscribe(messageType, handler)
}

func (c *Client) UnsubscribeAll(messageType int) {
	c.router.UnsubscribeAll(messageType)
}

// Send queues a message and returns without waiting for it to be written. It
// returns false if the queue is full, the client is closed, or the message can
// never be sent. Messages queued while disconnected are sent, in order, after
// the next connection is made; true does not mean that the server received it.
func (c *Client) Send(messageType int, data []byte) bool {
	return c.router.Send(messageType, data)
}
