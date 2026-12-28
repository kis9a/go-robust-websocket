package websocket

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// drainTimeout limits how long messages that had already arrived are still read
// after writing to the connection failed.
const drainTimeout = 5 * time.Second

// session ties the read, write and ping loops to the one connection they serve.
// When any loop fails the whole session stops, and it is reported once.
type session struct {
	conn     *websocket.Conn
	done     chan struct{} // closed when the session must stop
	markOnce sync.Once
	running  atomic.Int32
	finished chan struct{} // closed when all loops have returned
	opened   time.Time
	leaving  atomic.Bool // the peer closed for reasons of its own

	deadlineMu sync.Mutex
	draining   bool // the read deadline is final and must not be extended
}

func newSession(conn *websocket.Conn) *session {
	return &session{conn: conn, done: make(chan struct{}), finished: make(chan struct{}), opened: time.Now()}
}

// extendRead moves the read deadline, unless the session is draining.
func (s *session) extendRead(d time.Duration) {
	s.deadlineMu.Lock()
	defer s.deadlineMu.Unlock()
	if !s.draining {
		_ = s.conn.SetReadDeadline(time.Now().Add(d))
	}
}

// drain lets the read loop finish what the peer sent before it closed.
func (s *session) drain() {
	s.deadlineMu.Lock()
	defer s.deadlineMu.Unlock()
	if !s.draining {
		s.draining = true
		_ = s.conn.SetReadDeadline(time.Now().Add(drainTimeout))
	}
}

// markStopped makes the write loop take no more messages. It reports whether
// this call was the first; that caller must close the connection.
func (s *session) markStopped() bool {
	first := false
	s.markOnce.Do(func() {
		first = true
		close(s.done)
	})
	return first
}

// stop closes the connection, which makes all loops return. It reports whether
// this call was the one that stopped the session.
func (s *session) stop() bool {
	first := s.markStopped()
	if first {
		s.conn.Close()
	}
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

// SetConnection sets the connection to use. If the router was already started,
// it switches to conn at once and closes the previous connection.
func (r *Router) SetConnection(conn *websocket.Conn) {
	r.startMu.Lock()
	defer r.startMu.Unlock()
	r.connMu.Lock()
	r.conn = conn
	r.connMu.Unlock()
	if r.started {
		r.startCurrent()
	}
}

// Start runs the read, write and ping loops on the connection given to
// SetConnection, or on the next one if there is none yet. Loops of an earlier
// connection are stopped first, so there is never more than one set. Calling it
// again for a running connection does nothing.
func (r *Router) Start() {
	r.startMu.Lock()
	defer r.startMu.Unlock()
	r.started = true
	r.startCurrent()
}

func (r *Router) startCurrent() {
	r.connMu.RLock()
	conn, prev := r.conn, r.session
	r.connMu.RUnlock()

	switch {
	case conn == nil:
		if prev != nil {
			prev.stop()
		}
	case prev != nil && prev.conn == conn && !prev.stopped():
		// Already running.
	default:
		r.startSession(newSession(conn))
	}
}

// serve switches the router to s. If s was stopped before, nothing is started.
func (r *Router) serve(s *session) {
	r.startMu.Lock()
	defer r.startMu.Unlock()
	r.started = true
	r.startSession(s)
}

func (r *Router) startSession(s *session) {
	r.connMu.RLock()
	prev := r.session
	r.connMu.RUnlock()
	if prev != nil {
		prev.stop()
		<-prev.finished
	}

	r.connMu.Lock()
	defer r.connMu.Unlock()
	r.conn = s.conn
	// Wait takes connMu after the context is cancelled, so either it sees this
	// session or no session is started.
	if r.ctx.Err() != nil || s.stopped() {
		return
	}
	r.session = s

	loops := []func(*session){r.readLoop, r.writeLoop}
	if r.pingInterval > 0 {
		loops = append(loops, r.pingLoop)
	}
	s.running.Store(int32(len(loops)))
	r.wg.Add(len(loops))
	for _, loop := range loops {
		go func() {
			defer r.wg.Done()
			defer func() {
				if s.running.Add(-1) == 0 {
					close(s.finished)
				}
			}()
			loop(s)
		}()
	}
}

// awaitStopped waits until the loops of a stopped session have returned. An
// ordered handler that is still running can hold them up.
func (r *Router) awaitStopped(ctx context.Context) error {
	r.connMu.RLock()
	s := r.session
	r.connMu.RUnlock()
	if s == nil {
		return nil
	}
	select {
	case <-s.finished:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// fail stops the session after a loop saw an error, and reports the loss once.
func (r *Router) fail(s *session) {
	if s.stop() && r.onConnectionLost != nil {
		r.onConnectionLost(s)
	}
}

// writeFailed ends the session after a write error. A peer that closed the
// connection may have sent messages that are not read yet, so the read loop goes
// on until it reaches the end and reports the loss. After a timeout the peer is
// not responding, and there is nothing to wait for.
func (r *Router) writeFailed(s *session, err error) {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		r.fail(s)
		return
	}
	s.drain()
}

func (r *Router) readLoop(s *session) {
	// Without pings there are no pongs to wait for, and a quiet connection
	// must not be mistaken for a dead one.
	watch := r.pingInterval > 0 && r.pongWait > 0
	if watch {
		s.conn.SetPongHandler(func(string) error {
			s.extendRead(r.pongWait)
			return nil
		})
	}

	reply := s.conn.CloseHandler()
	s.conn.SetCloseHandler(func(code int, text string) error {
		switch code {
		case websocket.CloseNormalClosure, websocket.CloseGoingAway,
			websocket.CloseServiceRestart, websocket.CloseTryAgainLater:
			s.leaving.Store(true) // before the reply, which makes writes fail
		}
		return reply(code, text)
	})

	for r.ctx.Err() == nil {
		if watch {
			s.extendRead(r.pongWait)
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
			data := msg.messageType == websocket.TextMessage || msg.messageType == websocket.BinaryMessage
			if errors.Is(err, websocket.ErrCloseSent) && data && !msg.retried {
				// The peer cannot have the whole message, so sending it again
				// does not duplicate it. Only once, unless the peer just went
				// away: the message itself may be why it closed, for example
				// because it is too big, and it must not hold up the ones
				// behind it for ever. Control frames were meant for this
				// connection only.
				msg.retried = !s.leaving.Load()
				r.unsent = &msg
			}
			r.writeFailed(s, err)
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
				r.writeFailed(s, err)
				return
			}
		}
	}
}
