package backend

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

const (
	wsIdle = 60 * time.Second
	wsPing = 25 * time.Second
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

var roomRe = regexp.MustCompile(`^[a-z0-9_-]{1,32}$`)

type wsMsg struct {
	Type string `json:"type"`
	Room string `json:"room,omitempty"`
	User string `json:"user,omitempty"`
	Text string `json:"text,omitempty"`
	Time string `json:"time,omitempty"`
}

// WSHub tracks which clients are in which room. A client is in at most one
// room; the server (not the client) decides who receives a message.
type WSHub struct {
	mu    sync.RWMutex
	rooms map[string]map[*wsClient]struct{}
}

func NewWSHub() *WSHub { return &WSHub{rooms: map[string]map[*wsClient]struct{}{}} }

type wsClient struct {
	hub  *WSHub
	conn *websocket.Conn
	user string
	room string // guarded by hub.mu
	send chan []byte
	done chan struct{}
	once sync.Once
}

// ServeConn runs a client until it disconnects.
func (h *WSHub) ServeConn(conn *websocket.Conn, user string) {
	c := &wsClient{hub: h, conn: conn, user: user, send: make(chan []byte, 64), done: make(chan struct{})}
	go c.writePump()
	c.readPump()
}

// RoomSize returns the number of clients currently in room.
func (h *WSHub) RoomSize(room string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.rooms[room])
}

func (h *WSHub) removeLocked(c *wsClient) {
	if c.room == "" {
		return
	}
	delete(h.rooms[c.room], c)
	if len(h.rooms[c.room]) == 0 {
		delete(h.rooms, c.room)
	}
	c.room = ""
}

func (h *WSHub) join(c *wsClient, room string) (old string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	old = c.room
	h.removeLocked(c)
	c.room = room
	if h.rooms[room] == nil {
		h.rooms[room] = map[*wsClient]struct{}{}
	}
	h.rooms[room][c] = struct{}{}
	return old
}

func (h *WSHub) leave(c *wsClient) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	old := c.room
	h.removeLocked(c)
	return old
}

func (h *WSHub) broadcast(room string, m wsMsg) {
	m.Time = time.Now().Format("15:04:05")
	data, _ := json.Marshal(m)
	var slow []*wsClient
	h.mu.RLock()
	for c := range h.rooms[room] {
		if !c.enqueue(data) {
			slow = append(slow, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range slow { // too slow to keep up: disconnect it
		go c.close()
	}
}

func (c *wsClient) enqueue(b []byte) bool {
	select {
	case c.send <- b:
		return true
	default:
		return false
	}
}

func (c *wsClient) reply(typ, room, text string) {
	b, _ := json.Marshal(wsMsg{Type: typ, Room: room, Text: text, Time: time.Now().Format("15:04:05")})
	c.enqueue(b)
}

func (c *wsClient) close() {
	c.once.Do(func() {
		if room := c.hub.leave(c); room != "" {
			c.hub.broadcast(room, wsMsg{Type: "system", Room: room, Text: c.user + " left"})
		}
		close(c.done)
		c.conn.Close()
	})
}

func (c *wsClient) readPump() {
	defer c.close()
	c.conn.SetReadLimit(4096)
	_ = c.conn.SetReadDeadline(time.Now().Add(wsIdle))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(wsIdle))
	})
	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		_ = c.conn.SetReadDeadline(time.Now().Add(wsIdle))
		var m wsMsg
		if json.Unmarshal(data, &m) != nil {
			c.reply("error", "", "invalid JSON")
			continue
		}
		room := strings.ToLower(strings.TrimSpace(m.Room))
		switch m.Type {
		case "join":
			if !roomRe.MatchString(room) {
				c.reply("error", "", "room must be 1-32 chars: a-z, 0-9, _ or -")
				continue
			}
			old := c.hub.join(c, room)
			if old != "" && old != room {
				c.hub.broadcast(old, wsMsg{Type: "system", Room: old, Text: c.user + " left"})
			}
			c.reply("joined", room, "")
			c.hub.broadcast(room, wsMsg{Type: "system", Room: room, Text: c.user + " joined"})
		case "chat":
			text := strings.TrimSpace(m.Text)
			if text == "" || len(text) > 1000 {
				c.reply("error", "", "message must be 1-1000 characters")
				continue
			}
			c.hub.mu.RLock()
			member := c.room != "" && c.room == room
			c.hub.mu.RUnlock()
			if !member {
				c.reply("error", room, "you are not a member of room '"+room+"'")
				continue
			}
			c.hub.broadcast(room, wsMsg{Type: "chat", Room: room, User: c.user, Text: text})
		default:
			c.reply("error", "", "unknown message type")
		}
	}
}

func (c *wsClient) writePump() {
	t := time.NewTicker(wsPing)
	defer t.Stop()
	for {
		select {
		case <-c.done:
			return
		case data := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				c.close()
				return
			}
		case <-t.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.close()
				return
			}
		}
	}
}

// handleWS upgrades GET /ws. The JWT comes from the Authorization header or
// the ?token= query parameter (browsers cannot set headers on WebSockets).
func (a *App) handleWS(c *gin.Context) {
	tok := strings.TrimPrefix(c.GetHeader("Authorization"), "Bearer ")
	if tok == "" {
		tok = c.Query("token")
	}
	cl, err := a.Auth.Parse(tok)
	if err != nil {
		fail(c, http.StatusUnauthorized, "invalid or missing token")
		return
	}
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return // Upgrade already wrote the error response
	}
	a.WS.ServeConn(conn, cl.Username)
}
