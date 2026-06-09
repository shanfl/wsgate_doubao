package app

import (
	"github.com/gorilla/websocket"
	"sync"
	"time"
)

const HeartbeatTimeout = 60 // 心跳超时 60 秒

// Session 单个客户端连接
type Session struct {
	conn     *websocket.Conn
	uid      string
	activeAt int64
	send     chan []byte
	closed   bool
	mu       sync.Mutex
	worker   *Worker // 绑定所属读协程
}

var (
	sessMu   sync.RWMutex
	sessions = make(map[string]*Session, 150000)
)

// InitSession 初始化连接管理 + 心跳检测
func InitSession() {
	go heartbeatCheck()
}

// NewSession 创建新连接并完成均衡分配
func NewSession(conn *websocket.Conn, uid string) *Session {
	s := &Session{
		conn: conn,
		uid:  uid,
		send: make(chan []byte, SendChanCap),
	}
	s.RefreshActive()

	sessMu.Lock()
	sessions[uid] = s
	sessMu.Unlock()

	BindNewSession(s)
	return s
}

// RefreshActive 刷新活跃时间（心跳）
func (s *Session) RefreshActive() {
	s.mu.Lock()
	s.activeAt = time.Now().Unix()
	s.mu.Unlock()
}

// ReadLoop 网络读逻辑
func (s *Session) ReadLoop() {
	if IsShuttingDown() {
		s.Close()
		return
	}
	_, data, err := s.conn.ReadMessage()
	if err != nil {
		s.Close()
		return
	}
	s.RefreshActive()
	OnClientMsg(s, data)
}

// BatchWrite 批量发送消息
func (s *Session) BatchWrite() {
	for i := 0; i < BatchWriteSize; i++ {
		select {
		case msg, ok := <-s.send:
			if !ok {
				return
			}
			_ = s.conn.WriteMessage(websocket.TextMessage, msg)
		default:
			return
		}
	}
	// 还有未发送消息，重新入写队列
	if len(s.send) > 0 && !IsShuttingDown() {
		writeQueue <- s
	}
}

// Send 对外发送消息接口
func (s *Session) Send(msg []byte) {
	select {
	case s.send <- msg:
		writeQueue <- s
	default:
		s.Close()
	}
}

// IsClosed 判断连接是否已关闭
func (s *Session) IsClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Close 关闭连接，解绑计数
func (s *Session) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	_ = s.conn.Close()
	close(s.send)
	s.mu.Unlock()

	// 解绑，协程计数-1
	UnbindSession(s)

	sessMu.Lock()
	delete(sessions, s.uid)
	sessMu.Unlock()
}

// heartbeatCheck 定时心跳检测，踢掉僵连接
func heartbeatCheck() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		if IsShuttingDown() {
			return
		}
		now := time.Now().Unix()
		sessMu.RLock()
		for _, s := range sessions {
			s.mu.Lock()
			if !s.closed && now-s.activeAt > HeartbeatTimeout {
				s.closed = true
			}
			s.mu.Unlock()
		}
		sessMu.RUnlock()
	}
}

// OnClientMsg 客户端消息回调（可自定义业务）
var OnClientMsg = func(s *Session, data []byte) {
	s.Send(append([]byte("echo: "), data...))
}

// Broadcast 全局广播
func Broadcast(msg string) {
	sessMu.RLock()
	defer sessMu.RUnlock()
	for _, s := range sessions {
		s.Send([]byte(msg))
	}
}