package backend

import (
	"encoding/json"
	"errors"
	"log"
	"net"
	"sync"
	"time"
)

// UDPHub keeps subscriber return addresses and broadcasts datagrams.
// Delivery is best-effort: a lost datagram is simply lost.
type UDPHub struct {
	verify func(token string) (int64, error)
	mu     sync.Mutex
	conn   *net.UDPConn
	subs   map[string]*net.UDPAddr
}

func NewUDPHub(verify func(string) (int64, error)) *UDPHub {
	return &UDPHub{verify: verify, subs: map[string]*net.UDPAddr{}}
}

// Serve reads subscribe/unsubscribe datagrams until the socket is closed.
func (h *UDPHub) Serve(conn *net.UDPConn) error {
	h.mu.Lock()
	h.conn = conn
	h.mu.Unlock()
	buf := make([]byte, 2048)
	for {
		n, addr, err := conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			log.Printf("udp: read error: %v", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		h.handle(buf[:n], addr)
	}
}

func (h *UDPHub) handle(data []byte, addr *net.UDPAddr) {
	var m struct {
		Type  string `json:"type"`
		Token string `json:"token"`
	}
	if json.Unmarshal(data, &m) != nil {
		return
	}
	switch m.Type {
	case "subscribe":
		if _, err := h.verify(m.Token); err != nil {
			_ = h.write(addr, map[string]string{"type": "error", "error": "unauthorized"})
			return
		}
		h.mu.Lock()
		h.subs[addr.String()] = addr
		h.mu.Unlock()
		log.Printf("udp: %s subscribed", addr)
		_ = h.write(addr, map[string]string{"type": "subscribed"})
	case "unsubscribe":
		h.mu.Lock()
		delete(h.subs, addr.String())
		h.mu.Unlock()
		log.Printf("udp: %s unsubscribed", addr)
		_ = h.write(addr, map[string]string{"type": "unsubscribed"})
	}
}

func (h *UDPHub) write(addr *net.UDPAddr, v any) error {
	h.mu.Lock()
	c := h.conn
	h.mu.Unlock()
	if c == nil {
		return errors.New("udp socket not ready")
	}
	b, _ := json.Marshal(v)
	_, err := c.WriteToUDP(b, addr)
	return err
}

// Broadcast sends event to all subscribers and returns how many writes
// succeeded. A failing receiver is dropped; it never affects the server.
func (h *UDPHub) Broadcast(event any) int {
	h.mu.Lock()
	addrs := make([]*net.UDPAddr, 0, len(h.subs))
	for _, a := range h.subs {
		addrs = append(addrs, a)
	}
	h.mu.Unlock()

	sent := 0
	for _, a := range addrs {
		if err := h.write(a, event); err != nil {
			log.Printf("udp: dropping %s: %v", a, err)
			h.mu.Lock()
			delete(h.subs, a.String())
			h.mu.Unlock()
			continue
		}
		sent++
	}
	return sent
}

func (h *UDPHub) Subscribers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}
