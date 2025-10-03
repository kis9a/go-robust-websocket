package websocket

import (
	"context"
	"errors"
	"fmt"
	"net/http"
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
	mu               sync.RWMutex
	ctx              context.Context
	cancel           context.CancelFunc
	config           Config
	reconnectConfig  *ReconnectConfig
	reconnectTrigger chan struct{}
	reconnectWg      sync.WaitGroup
	stopReconnect    bool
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
	return &Client{
		url:              url,
		ctx:              ctx,
		cancel:           cancel,
		config:           config,
		reconnectTrigger: make(chan struct{}, 1),
		router:           NewRouter(config.RouterConfig),
	}
}

func NewClientWithReconnect(url string, config Config, reconnectConfig ReconnectConfig) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	client := &Client{
		url:              url,
		ctx:              ctx,
		cancel:           cancel,
		config:           config,
		reconnectConfig:  &reconnectConfig,
		reconnectTrigger: make(chan struct{}, 1),
		router:           NewRouter(config.RouterConfig),
	}
	client.startReconnectionLoop()
	return client
}

func (c *Client) Connect(ctx context.Context) error {
	err := c.connectInternal(ctx)
	if err != nil {
		return err
	}

	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()

	if conn != nil {
		c.router.SetConnection(conn)
		c.router.Start()
	}

	return nil
}

func (c *Client) connectInternal(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}

	dialer := &websocket.Dialer{
		HandshakeTimeout: c.config.HandshakeTimeout,
		ReadBufferSize:   c.config.ReadBufferSize,
		WriteBufferSize:  c.config.WriteBufferSize,
	}

	type connResult struct {
		conn *websocket.Conn
		resp *http.Response
		err  error
	}
	resultCh := make(chan connResult, 1)

	go func() {
		conn, resp, err := dialer.Dial(c.url, nil)
		resultCh <- connResult{conn: conn, resp: resp, err: err}
	}()

	select {
	case <-ctx.Done():
		return fmt.Errorf("connection cancelled: %w", ctx.Err())
	case result := <-resultCh:
		if result.err != nil {
			return fmt.Errorf("failed to connect: %w", result.err)
		}
		c.conn = result.conn
		c.stopReconnect = false
		return nil
	}
}

func (c *Client) Close() error {
	c.mu.Lock()

	c.stopReconnect = true

	if c.conn == nil {
		c.mu.Unlock()
		if c.router != nil {
			c.router.Close()
		}
		c.cancel()
		c.reconnectWg.Wait()
		// idempotent に成功扱い
		return nil
	}

	conn := c.conn
	c.conn = nil
	c.mu.Unlock()

	if c.router != nil {
		c.router.Shutdown()
	}

	var err error
	// sendQueue 停止後にコントロールフレームを直接送る
	closePayload := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
	err = conn.WriteControl(websocket.CloseMessage, closePayload, time.Now().Add(2*time.Second))

	if c.router != nil {
		c.router.Wait()
	}

	closeErr := conn.Close()

	c.cancel()
	c.reconnectWg.Wait()

	if err != nil {
		return fmt.Errorf("failed to send close message: %w", err)
	}
	return closeErr
}

func (c *Client) HandleDisconnect() {
	c.mu.Lock()
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
	c.mu.Unlock()

	if c.reconnectConfig != nil {
		c.triggerReconnect()
	}
}

func (c *Client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn != nil
}

func (c *Client) URL() string {
	return c.url
}

func (c *Client) Subscribe(messageType int, handler MessageHandler) {
	if c.router != nil {
		c.router.Subscribe(messageType, handler)
	}
}

func (c *Client) Unsubscribe(messageType int, handler MessageHandler) {
	if c.router != nil {
		c.router.Unsubscribe(messageType, handler)
	}
}

func (c *Client) UnsubscribeAll(messageType int) {
	if c.router != nil {
		c.router.UnsubscribeAll(messageType)
	}
}

func (c *Client) Send(messageType int, data []byte) bool {
	if c.router == nil {
		return false
	}
	return c.router.Send(messageType, data)
}
