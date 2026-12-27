package websocket

import (
	"math"
	"math/rand"
	"time"
)

type ReconnectConfig struct {
	InitialDelay      time.Duration
	MaxDelay          time.Duration
	Multiplier        float64
	MaxRetries        int
	OnReconnecting    func(attempt int, delay time.Duration)
	OnReconnected     func(attempt int)
	OnReconnectFailed func(err error)
}

func DefaultReconnectConfig() ReconnectConfig {
	return ReconnectConfig{
		InitialDelay: 1 * time.Second,
		MaxDelay:     30 * time.Second,
		Multiplier:   2.0,
		MaxRetries:   0,
	}
}

// setDefaults fills in what would otherwise make the client retry without any
// pause.
func (rc *ReconnectConfig) setDefaults() {
	def := DefaultReconnectConfig()
	if rc.InitialDelay <= 0 {
		rc.InitialDelay = def.InitialDelay
	}
	if rc.MaxDelay <= 0 {
		rc.MaxDelay = def.MaxDelay
	}
	if rc.Multiplier < 1 {
		rc.Multiplier = def.Multiplier
	}
}

func (rc *ReconnectConfig) calculateBackoff(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}

	delay := float64(rc.InitialDelay) * math.Pow(rc.Multiplier, float64(attempt))

	if delay > float64(rc.MaxDelay) {
		delay = float64(rc.MaxDelay)
	}

	jitter := delay * 0.25
	jitterAmount := (rand.Float64() * 2 * jitter) - jitter
	delay += jitterAmount

	// ジッター後に再度 [0, MaxDelay] へクランプ
	if delay > float64(rc.MaxDelay) {
		delay = float64(rc.MaxDelay)
	}

	if delay < 0 {
		delay = 0
	}

	return time.Duration(delay)
}

func (rc *ReconnectConfig) shouldRetry(attempt int) bool {
	if rc.MaxRetries <= 0 {
		return true
	}
	return attempt < rc.MaxRetries
}

// retryState carries the count of failed attempts over to the next loss. A server
// that accepts connections and closes them at once must not be retried without
// a growing delay.
type retryState struct {
	attempt     int
	connections int           // connectionCount when attempt was last valid
	waited      time.Duration // the delay before the last connection
}

// reconnect retries until there is a connection, the retries are used up or the
// client is closed.
func (c *Client) reconnect() error {
	if c.IsConnected() {
		return nil
	}
	c.mu.RLock()
	seen, uptime := c.connections, c.lastUptime
	c.mu.RUnlock()
	attempt := c.retry.attempt
	if seen != c.retry.connections || uptime > c.retry.waited {
		attempt = 0
	}
	c.retry = retryState{connections: seen}

	for ; !c.IsConnected(); attempt++ {
		if c.ctx.Err() != nil {
			return ErrReconnectStopped
		}

		// Connect made a connection in the meantime and it was lost again:
		// that is a new loss with its own retries.
		if n := c.connectionCount(); n != seen {
			seen, attempt = n, 0
		}

		if !c.reconnectConfig.shouldRetry(attempt) {
			// Requests that came in during this round are answered by it.
			select {
			case <-c.reconnectTrigger:
			default:
			}
			if c.connectionCount() != seen {
				continue
			}
			err := ErrMaxRetriesExceeded
			if c.reconnectConfig.OnReconnectFailed != nil {
				c.reconnectConfig.OnReconnectFailed(err)
			}
			return err
		}

		delay := c.reconnectConfig.calculateBackoff(attempt)

		if c.reconnectConfig.OnReconnecting != nil {
			c.reconnectConfig.OnReconnecting(attempt+1, delay)
		}

		select {
		case <-c.ctx.Done():
			return ErrReconnectStopped
		case <-time.After(delay):
		}

		opened, err := c.openIfDisconnected()
		if err != nil {
			continue
		}
		if opened {
			c.retry = retryState{attempt: attempt + 1, connections: seen + 1, waited: delay}
			if c.reconnectConfig.OnReconnected != nil {
				c.reconnectConfig.OnReconnected(attempt + 1)
			}
		}
		return nil
	}
	return nil
}

func (c *Client) connectionCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.connections
}

// openIfDisconnected leaves a connection alone that Connect made in the
// meantime. It reports whether it opened a new one.
func (c *Client) openIfDisconnected() (bool, error) {
	select {
	case c.connecting <- struct{}{}:
		defer func() { <-c.connecting }()
	case <-c.ctx.Done():
		return false, ErrReconnectStopped
	}
	if c.IsConnected() {
		return false, nil
	}
	if err := c.open(c.ctx); err != nil {
		return false, err
	}
	return true, nil
}

func (c *Client) startReconnectionLoop() {
	c.triggerReconnect()

	c.reconnectWg.Add(1)
	go func() {
		defer c.reconnectWg.Done()
		for {
			select {
			case <-c.ctx.Done():
				return
			case <-c.reconnectTrigger:
				_ = c.reconnect()
			}
		}
	}()
}

func (c *Client) triggerReconnect() {
	if c.reconnectConfig == nil {
		return
	}
	select {
	case c.reconnectTrigger <- struct{}{}:
	default:
	}
}
