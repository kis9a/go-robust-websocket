package websocket

import (
	"context"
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

func (c *Client) reconnect(ctx context.Context) error {
	if c.reconnectConfig == nil {
		return nil
	}

	attempt := 0
	for {
		c.mu.RLock()
		shouldStop := c.stopReconnect
		c.mu.RUnlock()

		if shouldStop {
			return ErrReconnectStopped
		}

		if !c.reconnectConfig.shouldRetry(attempt) {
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
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}

		c.mu.RLock()
		shouldStop = c.stopReconnect
		c.mu.RUnlock()

		if shouldStop {
			return ErrReconnectStopped
		}

		connCtx, cancel := context.WithTimeout(ctx, c.config.HandshakeTimeout)
		err := c.connectInternal(connCtx)
		cancel()

		if err == nil {
			c.mu.RLock()
			conn := c.conn
			c.mu.RUnlock()

			if conn != nil {
				c.router.SetConnection(conn)
				c.router.Start()
			}

			if c.reconnectConfig.OnReconnected != nil {
				c.reconnectConfig.OnReconnected(attempt + 1)
			}
			return nil
		}

		attempt++
	}
}

func (c *Client) startReconnectionLoop() {
	if c.reconnectConfig == nil {
		return
	}

	c.reconnectWg.Add(1)
	go func() {
		defer c.reconnectWg.Done()

		c.triggerReconnect()

		for {
			select {
			case <-c.ctx.Done():
				return
			case <-c.reconnectTrigger:
				c.mu.RLock()
				shouldStop := c.stopReconnect
				c.mu.RUnlock()

				if shouldStop {
					return
				}

				_ = c.reconnect(c.ctx)
			}
		}
	}()
}

func (c *Client) triggerReconnect() {
	select {
	case c.reconnectTrigger <- struct{}{}:
	default:
	}
}
