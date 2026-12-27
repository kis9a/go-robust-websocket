package websocket

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
	"unsafe"

	"github.com/gorilla/websocket"
)

// maxControlPayload is the limit RFC 6455 sets for control frames.
const maxControlPayload = 125

type MessageHandler func(messageType int, data []byte)

type Router struct {
	handlers      map[int][]MessageHandler
	handlersMu    sync.RWMutex
	sendQueue     chan sendMessage
	sendMu        sync.RWMutex
	sendClosed    bool
	sendQueueSize int
	pingInterval  time.Duration
	pongWait      time.Duration
	wg            sync.WaitGroup
	ctx           context.Context
	cancel        context.CancelFunc
	conn          *websocket.Conn
	connMu        sync.RWMutex
	writeMu       sync.Mutex
}

type sendMessage struct {
	messageType int
	data        []byte
}

type RouterConfig struct {
	SendQueueSize int
	PingInterval  time.Duration
	PongWait      time.Duration
}

func DefaultRouterConfig() RouterConfig {
	return RouterConfig{
		SendQueueSize: 256,
		PingInterval:  54 * time.Second,
		PongWait:      60 * time.Second,
	}
}

func NewRouter(config RouterConfig) *Router {
	ctx, cancel := context.WithCancel(context.Background())
	return &Router{
		handlers:      make(map[int][]MessageHandler),
		sendQueue:     make(chan sendMessage, config.SendQueueSize),
		sendQueueSize: config.SendQueueSize,
		pingInterval:  config.PingInterval,
		pongWait:      config.PongWait,
		ctx:           ctx,
		cancel:        cancel,
	}
}

func (r *Router) Subscribe(messageType int, handler MessageHandler) {
	r.handlersMu.Lock()
	defer r.handlersMu.Unlock()

	if r.handlers[messageType] == nil {
		r.handlers[messageType] = make([]MessageHandler, 0)
	}
	r.handlers[messageType] = append(r.handlers[messageType], handler)
}

// Unsubscribe removes one registration of handler. It must be the same function
// value that was passed to Subscribe: keep it in a variable, because writing a
// method value such as obj.Method twice creates two different functions.
func (r *Router) Unsubscribe(messageType int, handler MessageHandler) {
	r.handlersMu.Lock()
	defer r.handlersMu.Unlock()

	handlers := r.handlers[messageType]
	if handlers == nil {
		return
	}

	for i, h := range handlers {
		if sameFunc(h, handler) {
			r.handlers[messageType] = slices.Delete(handlers, i, i+1)
			break
		}
	}

	if len(r.handlers[messageType]) == 0 {
		delete(r.handlers, messageType)
	}
}

// sameFunc reports whether a and b are the same function value. Go cannot
// compare functions with ==, and reflect only exposes the code pointer, which
// all closures made from one function literal share. A func variable is a
// pointer to its closure, so comparing that pointer tells closures apart.
func sameFunc(a, b MessageHandler) bool {
	return *(*unsafe.Pointer)(unsafe.Pointer(&a)) == *(*unsafe.Pointer)(unsafe.Pointer(&b))
}

func (r *Router) UnsubscribeAll(messageType int) {
	r.handlersMu.Lock()
	defer r.handlersMu.Unlock()
	delete(r.handlers, messageType)
}

func (r *Router) dispatch(messageType int, data []byte) {
	r.handlersMu.RLock()
	hs := r.handlers[messageType]
	// スナップショットを作ってロックを早期解放
	handlers := append([]MessageHandler(nil), hs...)
	r.handlersMu.RUnlock()

	if handlers == nil {
		return
	}

	for _, handler := range handlers {
		r.wg.Add(1)
		go func(h MessageHandler) {
			defer r.wg.Done()
			// 読み取り側の再利用から守るためにコピーを渡す
			d := append([]byte(nil), data...)
			h(messageType, d)
		}(handler)
	}
}

// Send queues a message without blocking. It returns false if the queue is
// full, if the router is shut down, or if the message can never be sent
// (unknown type, or a control frame over 125 bytes).
func (r *Router) Send(messageType int, data []byte) bool {
	if !sendable(messageType, data) {
		return false
	}

	// The read lock keeps Shutdown from closing the queue during the send.
	r.sendMu.RLock()
	defer r.sendMu.RUnlock()
	if r.sendClosed {
		return false
	}

	select {
	// 呼び出し元が data を再利用しても安全なようにコピー
	case r.sendQueue <- sendMessage{messageType: messageType, data: append([]byte(nil), data...)}:
		return true
	default:
		return false
	}
}

func sendable(messageType int, data []byte) bool {
	switch messageType {
	case websocket.TextMessage, websocket.BinaryMessage:
		return true
	case websocket.CloseMessage, websocket.PingMessage, websocket.PongMessage:
		return len(data) <= maxControlPayload
	default:
		return false
	}
}

func (r *Router) SetConnection(conn *websocket.Conn) {
	r.connMu.Lock()
	defer r.connMu.Unlock()
	r.conn = conn
}

func (r *Router) Start() {
	r.wg.Add(1)
	go r.writeLoop()

	r.wg.Add(1)
	go r.readLoop()

	if r.pingInterval > 0 {
		r.wg.Add(1)
		go r.pingLoop()
	}
}

func (r *Router) readLoop() {
	defer r.wg.Done()

	for {
		select {
		case <-r.ctx.Done():
			return
		default:
			r.connMu.RLock()
			conn := r.conn
			r.connMu.RUnlock()

			if conn == nil {
				return
			}

			if r.pongWait > 0 {
				// 初期デッドライン
				_ = conn.SetReadDeadline(time.Now().Add(r.pongWait))
				// Pong 受信ごとにデッドライン延長
				conn.SetPongHandler(func(string) error {
					return conn.SetReadDeadline(time.Now().Add(r.pongWait))
				})
			}

			messageType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}

			if messageType == websocket.PongMessage {
				continue
			}

			r.dispatch(messageType, data)
		}
	}
}

func (r *Router) writeLoop() {
	defer r.wg.Done()

	for {
		select {
		case <-r.ctx.Done():
			return
		case msg, ok := <-r.sendQueue:
			if !ok {
				// チャネルクローズ時は終了
				return
			}
			r.connMu.RLock()
			conn := r.conn
			r.connMu.RUnlock()

			if conn == nil {
				return
			}

			r.writeMu.Lock()
			err := conn.WriteMessage(msg.messageType, msg.data)
			r.writeMu.Unlock()

			if err != nil {
				return
			}
		}
	}
}

func (r *Router) pingLoop() {
	defer r.wg.Done()

	ticker := time.NewTicker(r.pingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			r.connMu.RLock()
			conn := r.conn
			r.connMu.RUnlock()

			if conn == nil {
				return
			}

			r.writeMu.Lock()
			// Control フレームは WriteControl を推奨。締切も必ず設定。
			deadline := time.Now().Add(10 * time.Second)
			err := conn.WriteControl(websocket.PingMessage, nil, deadline)
			r.writeMu.Unlock()

			if err != nil {
				return
			}
		}
	}
}

func (r *Router) WriteMessage(messageType int, data []byte) error {
	r.connMu.RLock()
	conn := r.conn
	r.connMu.RUnlock()

	if conn == nil {
		return fmt.Errorf("connection is nil")
	}

	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	return conn.WriteMessage(messageType, data)
}

func (r *Router) Shutdown() {
	r.cancel()

	r.sendMu.Lock()
	defer r.sendMu.Unlock()
	if !r.sendClosed {
		r.sendClosed = true
		close(r.sendQueue)
	}
}

func (r *Router) Wait() {
	// Set deadlines to unblock any pending read/write operations
	// This must happen BEFORE waiting on the WaitGroup to prevent deadlock
	r.connMu.Lock()
	if r.conn != nil {
		deadline := time.Now()
		_ = r.conn.SetReadDeadline(deadline)
		_ = r.conn.SetWriteDeadline(deadline)
	}
	r.connMu.Unlock()

	r.wg.Wait()

	r.handlersMu.Lock()
	r.handlers = make(map[int][]MessageHandler)
	r.handlersMu.Unlock()
}

func (r *Router) Close() {
	r.Shutdown()
	r.Wait()
}
