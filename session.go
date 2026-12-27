package websocket

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// session ties the read, write and ping loops to the one connection they serve.
// When any loop fails the whole session stops, and it is reported once.
type session struct {
	conn     *websocket.Conn
	done     chan struct{}
	stopOnce sync.Once
	loops    sync.WaitGroup
}

// stop closes the connection, which makes all loops return. It reports whether
// this call was the one that stopped the session.
func (s *session) stop() bool {
	first := false
	s.stopOnce.Do(func() {
		first = true
		close(s.done)
		s.conn.Close()
	})
	return first
}

func (s *session) stopped() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// Start runs the read, write and ping loops on the connection given to
// SetConnection. Loops of an earlier connection are stopped first, so there is
// never more than one set. Calling it again for a running connection does
// nothing.
func (r *Router) Start() {
	r.startMu.Lock()
	defer r.startMu.Unlock()

	r.connMu.RLock()
	conn, prev := r.conn, r.session
	r.connMu.RUnlock()

	if conn == nil {
		return
	}
	if prev != nil {
		if prev.conn == conn && !prev.stopped() {
			return
		}
		prev.stop()
		prev.loops.Wait()
	}

	r.connMu.Lock()
	defer r.connMu.Unlock()
	// Wait takes connMu after the context is cancelled, so either it sees this
	// session or no session is started.
	if r.ctx.Err() != nil {
		return
	}
	s := &session{conn: conn, done: make(chan struct{})}
	r.session = s
	r.run(s, r.readLoop)
	r.run(s, r.writeLoop)
	if r.pingInterval > 0 {
		r.run(s, r.pingLoop)
	}
}

func (r *Router) run(s *session, loop func(*session)) {
	r.wg.Add(1)
	s.loops.Add(1)
	go func() {
		defer r.wg.Done()
		defer s.loops.Done()
		loop(s)
	}()
}

// fail stops the session after a loop saw an error, and reports the loss once.
func (r *Router) fail(s *session) {
	if s.stop() && r.onConnectionLost != nil {
		r.onConnectionLost(s.conn)
	}
}

func (r *Router) readLoop(s *session) {
	// Without pings there are no pongs to wait for, and a quiet connection
	// must not be mistaken for a dead one.
	watch := r.pingInterval > 0 && r.pongWait > 0
	extend := func(string) error {
		return s.conn.SetReadDeadline(time.Now().Add(r.pongWait))
	}
	if watch {
		s.conn.SetPongHandler(extend)
	}

	for r.ctx.Err() == nil {
		if watch {
			_ = extend("")
		}
		messageType, data, err := s.conn.ReadMessage()
		if err != nil {
			r.fail(s)
			return
		}
		r.dispatch(messageType, data)
	}
}

func (r *Router) writeLoop(s *session) {
	for {
		msg, ok := r.nextMessage(s)
		if !ok {
			return
		}
		if err := r.write(s.conn, msg); err != nil {
			r.fail(s)
			return
		}
	}
}

// nextMessage takes the next message to send, or returns false when the
// session or the router has stopped.
func (r *Router) nextMessage(s *session) (sendMessage, bool) {
	if r.unsent == nil {
		select {
		case <-r.ctx.Done():
			return sendMessage{}, false
		case <-s.done:
			return sendMessage{}, false
		case msg, ok := <-r.sendQueue:
			if !ok {
				return sendMessage{}, false
			}
			r.unsent = &msg
		}
	}
	// select picks at random when several cases are ready. If the connection is
	// already gone, leave the message for the next session.
	if s.stopped() {
		return sendMessage{}, false
	}
	msg := *r.unsent
	r.unsent = nil
	return msg, true
}

func (r *Router) write(conn *websocket.Conn, msg sendMessage) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	return conn.WriteMessage(msg.messageType, msg.data)
}

func (r *Router) pingLoop(s *session) {
	ticker := time.NewTicker(r.pingInterval)
	defer ticker.Stop()

	timeout := maxPingWriteWait
	if r.pongWait > 0 {
		timeout = min(timeout, r.pongWait)
	}

	for {
		select {
		case <-r.ctx.Done():
			return
		case <-s.done:
			return
		case <-ticker.C:
			// WriteControl may run alongside a data write, so writeMu is not
			// taken here: a data write that is stuck makes the ping time out,
			// and that is how a peer that stopped reading is noticed.
			deadline := time.Now().Add(timeout)
			if err := s.conn.WriteControl(websocket.PingMessage, nil, deadline); err != nil {
				r.fail(s)
				return
			}
		}
	}
}
