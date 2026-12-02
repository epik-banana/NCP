package backend

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func fakeVerify(tok string) (int64, error) {
	switch tok {
	case "alice1", "alice2":
		return 1, nil
	case "bob":
		return 2, nil
	}
	return 0, errors.New("bad token")
}

// ---------- TCP: same-user delivery, other-user isolation ----------

func dialTCP(t *testing.T, addr, tok string) (net.Conn, *bufio.Reader, string) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	fmt.Fprintf(c, `{"type":"auth","token":%q}`+"\n", tok)
	r := bufio.NewReader(c)
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("no auth reply: %v", err)
	}
	var m struct {
		Type    string `json:"type"`
		Session string `json:"session"`
	}
	if err := json.Unmarshal([]byte(line), &m); err != nil || m.Type != "auth_ok" {
		t.Fatalf("expected auth_ok, got %q", line)
	}
	return c, r, m.Session
}

func TestTCPProgressIsolation(t *testing.T) {
	h := NewTCPHub(fakeVerify)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go h.Serve(ln)
	addr := ln.Addr().String()

	a1, r1, s1 := dialTCP(t, addr, "alice1") // session that "made" the update
	a2, r2, _ := dialTCP(t, addr, "alice2")  // second session, same user
	b, rb, _ := dialTCP(t, addr, "bob")      // different user

	n := h.Publish(1, s1, map[string]any{"type": "progress_updated", "manga_id": "one-piece", "chapter": 5})
	if n != 1 {
		t.Fatalf("expected 1 delivery, got %d", n)
	}

	_ = a2.SetReadDeadline(time.Now().Add(time.Second))
	line, err := r2.ReadString('\n')
	if err != nil || !strings.Contains(line, "progress_updated") {
		t.Fatalf("second session of same user did not receive event: %v %q", err, line)
	}
	_ = b.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err := rb.ReadString('\n'); err == nil {
		t.Fatal("a different user received a private event")
	}
	_ = a1.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err := r1.ReadString('\n'); err == nil {
		t.Fatal("originating session should not receive its own event")
	}
}

func TestTCPRejectsBadAuth(t *testing.T) {
	h := NewTCPHub(fakeVerify)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	go h.Serve(ln)

	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fmt.Fprintf(c, `{"type":"auth","token":"nope"}`+"\n")
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, _ := bufio.NewReader(c).ReadString('\n')
	if !strings.Contains(line, "unauthorized") {
		t.Fatalf("expected unauthorized, got %q", line)
	}
}

// ---------- UDP: only subscribers receive ----------

func TestUDPSubscribers(t *testing.T) {
	h := NewUDPHub(fakeVerify)
	sa, _ := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	srv, err := net.ListenUDP("udp", sa)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	go h.Serve(srv)

	newClient := func() *net.UDPConn {
		c, err := net.DialUDP("udp", nil, srv.LocalAddr().(*net.UDPAddr))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	read := func(c *net.UDPConn, d time.Duration) (string, error) {
		buf := make([]byte, 2048)
		_ = c.SetReadDeadline(time.Now().Add(d))
		n, err := c.Read(buf)
		return string(buf[:n]), err
	}

	sub, other := newClient(), newClient()
	fmt.Fprintf(sub, `{"type":"subscribe","token":"alice1"}`)
	if msg, err := read(sub, time.Second); err != nil || !strings.Contains(msg, "subscribed") {
		t.Fatalf("no subscribe ack: %v %q", err, msg)
	}

	if sent := h.Broadcast(map[string]any{"type": "new_chapter", "manga_id": "one-piece", "chapter": 1121}); sent != 1 {
		t.Fatalf("expected 1 datagram sent, got %d", sent)
	}
	if msg, err := read(sub, time.Second); err != nil || !strings.Contains(msg, "new_chapter") {
		t.Fatalf("subscriber did not get event: %v %q", err, msg)
	}
	if _, err := read(other, 300*time.Millisecond); err == nil {
		t.Fatal("unsubscribed client received a datagram")
	}
}

// ---------- WebSocket: room isolation ----------

func wsRead(c *websocket.Conn, want string, d time.Duration) (wsMsg, bool) {
	deadline := time.Now().Add(d)
	for {
		_ = c.SetReadDeadline(deadline)
		_, data, err := c.ReadMessage()
		if err != nil {
			return wsMsg{}, false
		}
		var m wsMsg
		if json.Unmarshal(data, &m) == nil && m.Type == want {
			return m, true
		}
	}
}

func TestWebSocketRoomIsolation(t *testing.T) {
	hub := NewWSHub()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		hub.ServeConn(conn, r.URL.Query().Get("user"))
	}))
	defer srv.Close()

	dial := func(user, room string) *websocket.Conn {
		url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/?user=" + user
		c, _, err := websocket.DefaultDialer.Dial(url, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		_ = c.WriteJSON(wsMsg{Type: "join", Room: room})
		if _, ok := wsRead(c, "joined", 2*time.Second); !ok {
			t.Fatalf("%s: no joined ack", user)
		}
		return c
	}
	alice, bob, charlie := dial("alice", "general"), dial("bob", "general"), dial("charlie", "other")

	_ = alice.WriteJSON(wsMsg{Type: "chat", Room: "general", Text: "Chapter 26 is out!"})
	if m, ok := wsRead(bob, "chat", 2*time.Second); !ok || m.Text != "Chapter 26 is out!" || m.User != "alice" {
		t.Fatalf("bob did not receive alice's message: %+v ok=%v", m, ok)
	}

	// Charlie (room "other") posts to "general", which he has not joined: the
	// server must answer with an error. Anything of type "chat" that reaches
	// him before that error would be a room-isolation leak.
	_ = charlie.WriteJSON(wsMsg{Type: "chat", Room: "general", Text: "sneaky"})
	leaked, gotErr := false, false
	_ = charlie.SetReadDeadline(time.Now().Add(2 * time.Second))
	for !gotErr {
		_, data, err := charlie.ReadMessage()
		if err != nil {
			break
		}
		var m wsMsg
		if json.Unmarshal(data, &m) == nil {
			if m.Type == "chat" {
				leaked = true
			}
			if m.Type == "error" {
				gotErr = true
			}
		}
	}
	if leaked {
		t.Fatal("charlie (other room) received a chat message from 'general'")
	}
	if !gotErr {
		t.Fatal("expected an error when posting to a room you are not in")
	}
	// (A timed-out read poisons a gorilla connection, so bob is read once, last.)
	if _, ok := wsRead(bob, "chat", 300*time.Millisecond); ok {
		t.Fatal("non-member message reached room 'general'")
	}

	// Disconnect cleanup: the hub forgets the client, service keeps working.
	bob.Close()
	deadline := time.Now().Add(2 * time.Second)
	for hub.RoomSize("general") != 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := hub.RoomSize("general"); got != 1 {
		t.Fatalf("expected 1 client left in 'general', got %d", got)
	}
}
