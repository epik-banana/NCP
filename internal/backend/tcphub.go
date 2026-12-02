package backend

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log"
	"net"
	"sync"
	"time"
)

// TCPHub pushes progress events to the *same user's* other TUI sessions.
//
// Framing: one JSON object per line ('\n'), because TCP is a byte stream.
// The first line from a client must be {"type":"auth","token":"<JWT>"}.
type TCPHub struct {
	verify   func(token string) (int64, error)
	mu       sync.RWMutex
	sessions map[int64]map[string]*tcpSession // userID -> sessionID -> session
}

type tcpSession struct {
	id   string
	conn net.Conn
	wmu  sync.Mutex
}

func NewTCPHub(verify func(string) (int64, error)) *TCPHub {
	return &TCPHub{verify: verify, sessions: map[int64]map[string]*tcpSession{}}
}

func randID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *tcpSession) write(b []byte) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_ = s.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	_, err := s.conn.Write(b)
	return err
}

func (s *tcpSession) sendJSON(v any) error {
	b, _ := json.Marshal(v)
	return s.write(append(b, '\n'))
}

// Serve accepts connections until the listener is closed.
func (h *TCPHub) Serve(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go h.handle(conn)
	}
}

func (h *TCPHub) handle(conn net.Conn) {
	defer conn.Close()
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 4096), 64*1024)

	// The first message must authenticate within 10 seconds.
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	if !sc.Scan() {
		return
	}
	var first struct {
		Type  string `json:"type"`
		Token string `json:"token"`
	}
	tmp := &tcpSession{conn: conn}
	if json.Unmarshal(sc.Bytes(), &first) != nil || first.Type != "auth" {
		_ = tmp.sendJSON(map[string]string{"type": "error", "error": "first message must be auth"})
		return
	}
	uid, err := h.verify(first.Token)
	if err != nil {
		_ = tmp.sendJSON(map[string]string{"type": "error", "error": "unauthorized"})
		return
	}
	_ = conn.SetReadDeadline(time.Time{})

	s := &tcpSession{id: randID(), conn: conn}
	h.add(uid, s)
	defer h.remove(uid, s.id)
	log.Printf("tcp: user %d session %s connected", uid, s.id)

	if err := s.sendJSON(map[string]string{"type": "auth_ok", "session": s.id}); err != nil {
		return
	}
	// Read loop: detects disconnects and answers pings.
	for sc.Scan() {
		var m struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(sc.Bytes(), &m) == nil && m.Type == "ping" {
			_ = s.sendJSON(map[string]string{"type": "pong"})
		}
	}
	log.Printf("tcp: user %d session %s disconnected", uid, s.id)
}

func (h *TCPHub) add(uid int64, s *tcpSession) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.sessions[uid] == nil {
		h.sessions[uid] = map[string]*tcpSession{}
	}
	h.sessions[uid][s.id] = s
}

func (h *TCPHub) remove(uid int64, id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.sessions[uid], id)
	if len(h.sessions[uid]) == 0 {
		delete(h.sessions, uid)
	}
}

// Publish sends event to every session of uid except exceptSession.
// It returns how many sessions received it.
func (h *TCPHub) Publish(uid int64, exceptSession string, event any) int {
	data, err := json.Marshal(event)
	if err != nil {
		return 0
	}
	data = append(data, '\n')

	h.mu.RLock()
	var targets []*tcpSession
	for id, s := range h.sessions[uid] {
		if id != exceptSession {
			targets = append(targets, s)
		}
	}
	h.mu.RUnlock()

	n := 0
	for _, s := range targets {
		if err := s.write(data); err != nil {
			s.conn.Close() // read loop exits and unregisters the session
			continue
		}
		n++
	}
	return n
}
