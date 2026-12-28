package websocket

import (
	"context"
	"errors"
	"fmt"
	"math"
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
	session          *session      // the current connection, nil when disconnected
	connections      int           // how many connections were opened so far
	lastUptime       time.Duration // how long the last lost connection had lasted
	mu               sync.RWMutex  // guards session, connections, lastUptime and closed
	connecting       chan struct{} // holds one token while a connection is being opened
	ctx              context.Context
	cancel           context.CancelFunc
	config           Config
	reconnectConfig  *ReconnectConfig
	reconnectTrigger chan struct{}
	reconnectWg      sync.WaitGroup
	retry            retryState // used by the reconnect goroutine only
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
// Delays and a Multiplier that are not set get the values of
// DefaultReconnectConfig.
func NewClientWithReconnect(url string, config Config, reconnectConfig ReconnectConfig) *Client {
	client := NewClient(url, config)
	reconnectConfig.setDefaults()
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
	// select picks at random when several cases are ready. A call that was
	// already cancelled must not cost a working connection.
	if ctx.Err() != nil {
		return c.connectError(ctx, ctx.Err())
	}

	dropped := c.dropConnection()
	err := c.open(ctx)
	if err != nil && dropped {
		// The old connection is gone, so auto-reconnect has to take over.
		c.triggerReconnect()
	}
	return err
}

// open dials and starts the loops. The caller must hold c.connecting and must
// have dropped the previous connection.
func (c *Client) open(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(c.ctx, cancel)()

	if err := c.router.awaitStopped(ctx); err != nil {
		return c.connectError(ctx, err)
	}
	conn, err := c.dial(ctx)
	if err != nil {
		return c.connectError(ctx, err)
	}

	s := newSession(conn)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		conn.Close()
		return errClosed()
	}
	c.session = s
	c.connections++
	c.mu.Unlock()

	c.router.serve(s)
	return nil
}

func (c *Client) connectError(ctx context.Context, err error) error {
	if c.ctx.Err() != nil {
		return errClosed()
	}
	ctxErr := ctx.Err()
	// The deadline is also set on the socket, which can time out a moment
	// before the context does.
	if deadline, ok := ctx.Deadline(); ok && ctxErr == nil && !time.Now().Before(deadline) {
		ctxErr = context.DeadlineExceeded
	}
	if ctxErr != nil {
		return fmt.Errorf("connection cancelled: %w", ctxErr)
	}
	return fmt.Errorf("failed to connect: %w", err)
}

// dial gives up as soon as ctx is done, and leaves no connection behind when it
// does.
func (c *Client) dial(ctx context.Context) (*websocket.Conn, error) {
	// gorilla/websocket does not watch for cancellation while it waits for the
	// handshake response. Closing the network connection interrupts it.
	release := func() bool { return true }
	dialer := &websocket.Dialer{
		HandshakeTimeout: c.config.HandshakeTimeout,
		ReadBufferSize:   c.config.ReadBufferSize,
		WriteBufferSize:  c.config.WriteBufferSize,
		NetDialContext: func(netCtx context.Context, network, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(netCtx, network, addr)
			if err == nil {
				release = context.AfterFunc(ctx, func() { conn.Close() })
			}
			return conn, err
		},
	}

	conn, _, err := dialer.DialContext(ctx, c.url, nil)
	if !release() && err == nil {
		// Cancelled just as the handshake finished.
		conn.Close()
		err = ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	return conn, nil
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
	s := c.session
	c.session = nil
	c.mu.Unlock()

	c.cancel()
	c.router.Shutdown()

	var err error
	if s != nil {
		// sendQueue 停止後にコントロールフレームを直接送る
		closePayload := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
		err = s.conn.WriteControl(websocket.CloseMessage, closePayload, time.Now().Add(2*time.Second))
		s.stop()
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
	s := c.session
	// Stop the write loop before IsConnected turns false. It would otherwise
	// take messages queued from now on and lose them on the closed connection.
	first := s != nil && s.markStopped()
	c.session = nil
	// Dropped on purpose, which says nothing against the server.
	c.lastUptime = math.MaxInt64
	c.mu.Unlock()

	if first {
		s.conn.Close()
	}
	return s != nil
}

// connectionLost runs when a connection failed on its own. A connection that
// was already dropped or replaced is ignored, so one loss starts one reconnect.
func (c *Client) connectionLost(s *session) {
	c.mu.Lock()
	current := c.session == s
	if current {
		c.session = nil
		c.lastUptime = time.Since(s.opened)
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
	return c.session != nil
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
