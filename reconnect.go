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

// reconnect retries until there is a connection, the retries are used up or the
// client is closed.
func (c *Client) reconnect() error {
	for attempt := 0; !c.IsConnected(); attempt++ {
		if c.ctx.Err() != nil {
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
		case <-c.ctx.Done():
			return ErrReconnectStopped
		case <-time.After(delay):
		}

		opened, err := c.openIfDisconnected()
		if err != nil {
			continue
		}
		if opened && c.reconnectConfig.OnReconnected != nil {
			c.reconnectConfig.OnReconnected(attempt + 1)
		}
		return nil
	}
	return nil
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
