// Command tui is the MangaHub terminal client (tview).
//
// Threading rule: widgets are only touched on the tview event loop. Network
// goroutines (TCP, UDP, WebSocket, HTTP) hand results over with
// app.QueueUpdateDraw.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gdamore/tcell/v2"
	"github.com/gorilla/websocket"
	"github.com/rivo/tview"
)

type manga struct {
	ID            string   `json:"id"`
	Title         string   `json:"title"`
	Author        string   `json:"author"`
	Genres        []string `json:"genres"`
	Status        string   `json:"status"`
	TotalChapters int      `json:"total_chapters"`
	Description   string   `json:"description"`
}

type libItem struct {
	MangaID        string `json:"manga_id"`
	Title          string `json:"title"`
	Status         string `json:"status"`
	CurrentChapter int    `json:"current_chapter"`
	TotalChapters  int    `json:"total_chapters"`
	Version        int    `json:"version"`
}

type ui struct {
	app   *tview.Application
	pages *tview.Pages
	hc    *http.Client

	httpBase, tcpAddr, udpAddr, wsURL string

	// Shared with network goroutines (guarded by mu).
	mu                         sync.Mutex
	token, username, session   string
	httpSt, tcpSt, udpSt, wsSt string
	subscribed                 bool
	room                       string
	udpConn                    *net.UDPConn

	wsMu   sync.Mutex // serialises WebSocket writes
	wsConn *websocket.Conn

	// Event-loop-only state.
	loginForm *tview.Form
	loginErr  *tview.TextView
	header    *tview.TextView
	statusBar *tview.TextView
	details   *tview.TextView
	chat      *tview.TextView
	alerts    *tview.TextView
	info      *tview.TextView
	content   *tview.Pages
	search    *tview.InputField
	roomInput *tview.InputField
	msgInput  *tview.InputField
	list      *tview.List
	libTable  *tview.Table
	results   []manga
	library   []libItem
	unread    int
	tab       string
	mainBuilt bool
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	base := strings.TrimRight(env("MANGAHUB_HTTP", "http://localhost:8080"), "/")
	u := &ui{
		app:      tview.NewApplication(),
		pages:    tview.NewPages(),
		hc:       &http.Client{Timeout: 5 * time.Second},
		httpBase: base,
		tcpAddr:  env("MANGAHUB_TCP", "localhost:9090"),
		udpAddr:  env("MANGAHUB_UDP", "localhost:9091"),
		wsURL:    strings.Replace(base, "http", "ws", 1) + "/ws",
		room:     "general",
		httpSt:   "[yellow]checking",
		tcpSt:    "[yellow]not started",
		udpSt:    "[yellow]not started",
		wsSt:     "[yellow]not started",
	}
	u.buildLogin()
	u.app.SetInputCapture(u.globalKeys)
	if err := u.app.SetRoot(u.pages, true).EnableMouse(true).Run(); err != nil {
		panic(err)
	}
}

// modal centres p in the screen.
func modal(p tview.Primitive, width, height int) tview.Primitive {
	return tview.NewFlex().
		AddItem(nil, 0, 1, false).
		AddItem(tview.NewFlex().SetDirection(tview.FlexRow).
			AddItem(nil, 0, 1, false).
			AddItem(p, height, 1, true).
			AddItem(nil, 0, 1, false), width, 1, true).
		AddItem(nil, 0, 1, false)
}

// ---------------------------------------------------------------- HTTP ----

// call performs a JSON request. Non-2xx responses become errors carrying the
// backend's {"error": "..."} message.
func (u *ui) call(method, path string, body, out any) (int, error) {
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, u.httpBase+path, rdr)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	u.mu.Lock()
	tok, sess := u.token, u.session
	u.mu.Unlock()
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if sess != "" {
		req.Header.Set("X-Session-ID", sess) // lets the backend skip this session on TCP push
	}
	resp, err := u.hc.Do(req)
	if err != nil {
		return 0, fmt.Errorf("backend unreachable: %v", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(data, &e)
		if e.Error == "" {
			e.Error = http.StatusText(resp.StatusCode)
		}
		return resp.StatusCode, fmt.Errorf("%s (HTTP %d)", e.Error, resp.StatusCode)
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

// say writes to the status bar (event loop only); msg may be called anywhere.
func (u *ui) say(s string) { u.statusBar.SetText(s) }

// QueueUpdateDraw blocks until the queued function has run, so calling it from
// the event loop itself would deadlock. Queueing from a new goroutine is safe
// from anywhere.
func (u *ui) msg(s string) { go u.app.QueueUpdateDraw(func() { u.say(s) }) }

func errText(err error) string { return "[red]" + tview.Escape(err.Error()) }

// --------------------------------------------------------------- login ----

func (u *ui) buildLogin() {
	u.loginErr = tview.NewTextView().SetDynamicColors(true)
	u.loginForm = tview.NewForm().
		AddInputField("Username", "", 24, nil, nil).
		AddPasswordField("Password", "", 24, '*', nil).
		AddButton("Login", func() { u.doAuth(false) }).
		AddButton("Register", func() { u.doAuth(true) }).
		AddButton("Quit", func() { u.app.Stop() })
	u.loginForm.SetBorder(true).SetTitle(" MangaHub - Login / Register ")
	box := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(u.loginForm, 11, 0, true).
		AddItem(u.loginErr, 3, 0, false)
	u.pages.AddPage("login", modal(box, 56, 14), true, true)
}

func (u *ui) doAuth(register bool) {
	name := strings.TrimSpace(u.loginForm.GetFormItemByLabel("Username").(*tview.InputField).GetText())
	pass := u.loginForm.GetFormItemByLabel("Password").(*tview.InputField).GetText()
	u.loginErr.SetText("[yellow]Contacting backend...")
	creds := map[string]string{"username": name, "password": pass}
	go func() {
		fail := func(err error) {
			u.app.QueueUpdateDraw(func() { u.loginErr.SetText(errText(err)) })
		}
		if register {
			if _, err := u.call("POST", "/api/auth/register", creds, nil); err != nil {
				fail(err)
				return
			}
		}
		var out struct {
			Token    string `json:"token"`
			Username string `json:"username"`
		}
		if _, err := u.call("POST", "/api/auth/login", creds, &out); err != nil {
			fail(err)
			return
		}
		u.mu.Lock()
		u.token, u.username = out.Token, out.Username
		u.mu.Unlock()
		u.app.QueueUpdateDraw(u.enterMain)
	}()
}

// ---------------------------------------------------------- main layout ----

func (u *ui) enterMain() {
	if u.mainBuilt {
		return
	}
	u.mainBuilt = true
	u.header = tview.NewTextView().SetDynamicColors(true)
	u.statusBar = tview.NewTextView().SetDynamicColors(true)
	u.content = tview.NewPages()
	u.content.AddPage("browser", u.buildBrowser(), true, true)
	u.content.AddPage("library", u.buildLibrary(), true, false)
	u.content.AddPage("chat", u.buildChat(), true, false)
	u.content.AddPage("alerts", u.buildAlerts(), true, false)
	u.content.AddPage("info", u.buildInfo(), true, false)

	root := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(u.header, 1, 0, false).
		AddItem(u.content, 0, 1, true).
		AddItem(u.statusBar, 1, 0, false)
	u.pages.AddAndSwitchToPage("main", root, true)
	u.say("[green]Logged in. F1-F5 switch screens, Ctrl-C quits.")

	go u.tcpLoop()
	u.startUDP()
	go u.wsLoop()
	go u.healthLoop()
	u.doSearch("")
	u.refreshLibrary()
	u.show("browser")
}

func (u *ui) globalKeys(ev *tcell.EventKey) *tcell.EventKey {
	if !u.mainBuilt || u.pages.HasPage("modal") {
		return ev
	}
	switch ev.Key() {
	case tcell.KeyF1:
		u.show("browser")
	case tcell.KeyF2:
		u.show("library")
	case tcell.KeyF3:
		u.show("chat")
	case tcell.KeyF4:
		u.show("alerts")
	case tcell.KeyF5:
		u.show("info")
	default:
		return ev
	}
	return nil
}

func (u *ui) show(tab string) {
	u.tab = tab
	u.content.SwitchToPage(tab)
	switch tab {
	case "browser":
		u.app.SetFocus(u.list)
	case "library":
		u.app.SetFocus(u.libTable)
		u.refreshLibrary()
	case "chat":
		u.app.SetFocus(u.msgInput)
	case "alerts":
		u.unread = 0
		u.app.SetFocus(u.alerts)
	case "info":
		u.refreshInfo()
		u.app.SetFocus(u.info)
	}
	u.renderHeader()
}

func (u *ui) renderHeader() {
	tabs := []struct{ id, label string }{
		{"browser", "F1 Browse"}, {"library", "F2 Library"}, {"chat", "F3 Discussion"},
		{"alerts", "F4 Alerts"}, {"info", "F5 Status/Help"},
	}
	var sb strings.Builder
	for _, t := range tabs {
		label := t.label
		if t.id == "alerts" && u.unread > 0 {
			label = fmt.Sprintf("%s (%d new)", label, u.unread)
		}
		if t.id == u.tab {
			sb.WriteString("[black:white] " + label + " [-:-]")
		} else {
			sb.WriteString(" " + label + " ")
		}
	}
	u.mu.Lock()
	name := u.username
	u.mu.Unlock()
	sb.WriteString("   user: " + tview.Escape(name))
	u.header.SetText(sb.String())
}

// ------------------------------------------------------------- browser ----

func (u *ui) buildBrowser() tview.Primitive {
	u.search = tview.NewInputField().SetLabel("Search: ")
	u.list = tview.NewList().ShowSecondaryText(true)
	u.details = tview.NewTextView().SetDynamicColors(true).SetWrap(true)
	u.details.SetBorder(true).SetTitle(" Details ")

	u.search.SetDoneFunc(func(key tcell.Key) {
		if key == tcell.KeyEnter {
			u.doSearch(strings.TrimSpace(u.search.GetText()))
			u.app.SetFocus(u.list)
		}
	})
	u.list.SetChangedFunc(func(i int, _, _ string, _ rune) { u.showDetails(i) })
	u.list.SetSelectedFunc(func(i int, _, _ string, _ rune) { u.addToLibrary(i) })
	u.list.SetInputCapture(func(ev *tcell.EventKey) *tcell.EventKey {
		if ev.Key() == tcell.KeyRune {
			switch ev.Rune() {
			case '/':
				u.app.SetFocus(u.search)
				return nil
			case 'R':
				u.release(u.list.GetCurrentItem())
				return nil
			}
		}
		return ev
	})

	left := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(u.search, 1, 0, false).
		AddItem(u.list, 0, 1, true)
	left.SetBorder(true).SetTitle(" Manga: Enter=add to library  /=search  R=release (admin) ")
	return tview.NewFlex().AddItem(left, 0, 1, true).AddItem(u.details, 0, 1, false)
}

func (u *ui) doSearch(q string) {
	go func() {
		var out struct {
			Manga []manga `json:"manga"`
		}
		if _, err := u.call("GET", "/api/manga?q="+url.QueryEscape(q), nil, &out); err != nil {
			u.msg("[red]Search failed: " + tview.Escape(err.Error()))
			return
		}
		u.app.QueueUpdateDraw(func() {
			u.results = out.Manga
			u.list.Clear()
			for _, m := range u.results {
				u.list.AddItem(m.Title, fmt.Sprintf("%s | %d chapters", m.Author, m.TotalChapters), 0, nil)
			}
			if len(u.results) == 0 {
				u.details.SetText("[yellow]No results.")
				u.say("[yellow]No manga matched your search.")
				return
			}
			u.showDetails(0)
			u.say(fmt.Sprintf("[green]%d result(s).", len(u.results)))
		})
	}()
}

func (u *ui) showDetails(i int) {
	if i < 0 || i >= len(u.results) {
		return
	}
	m := u.results[i]
	u.details.SetText(fmt.Sprintf("[yellow]%s[-]\n\nAuthor:   %s\nGenres:   %s\nStatus:   %s\nChapters: %d\n\n%s",
		tview.Escape(m.Title), tview.Escape(m.Author), tview.Escape(strings.Join(m.Genres, ", ")),
		tview.Escape(m.Status), m.TotalChapters, tview.Escape(m.Description)))
}

func (u *ui) addToLibrary(i int) {
	if i < 0 || i >= len(u.results) {
		return
	}
	m := u.results[i]
	go func() {
		if _, err := u.call("POST", "/api/library", map[string]string{"manga_id": m.ID}, nil); err != nil {
			u.msg(errText(err))
			return
		}
		u.msg("[green]Added '" + tview.Escape(m.Title) + "' to your library.")
		u.app.QueueUpdateDraw(u.refreshLibrary)
	}()
}

func (u *ui) release(i int) {
	if i < 0 || i >= len(u.results) {
		return
	}
	m := u.results[i]
	go func() {
		var out struct {
			Manga   manga `json:"manga"`
			UDPSent int   `json:"udp_sent"`
		}
		if _, err := u.call("POST", "/api/admin/manga/"+url.PathEscape(m.ID)+"/release", map[string]any{}, &out); err != nil {
			u.msg(errText(err))
			return
		}
		u.msg(fmt.Sprintf("[green]Released chapter %d of '%s'. UDP datagrams sent: %d",
			out.Manga.TotalChapters, tview.Escape(m.Title), out.UDPSent))
		u.app.QueueUpdateDraw(func() {
			for j := range u.results {
				if u.results[j].ID == out.Manga.ID {
					u.results[j] = out.Manga
				}
			}
			u.showDetails(u.list.GetCurrentItem())
		})
	}()
}

// ------------------------------------------------------------- library ----

func (u *ui) buildLibrary() tview.Primitive {
	u.libTable = tview.NewTable().SetSelectable(true, false).SetFixed(1, 0)
	u.libTable.SetBorder(true).SetTitle(" My Library: Enter=update chapter/status  r=refresh ")
	u.libTable.SetSelectedFunc(func(row, _ int) {
		if row >= 1 && row-1 < len(u.library) {
			u.updateForm(row - 1)
		}
	})
	u.libTable.SetInputCapture(func(ev *tcell.EventKey) *tcell.EventKey {
		if ev.Key() == tcell.KeyRune && ev.Rune() == 'r' {
			u.refreshLibrary()
			return nil
		}
		return ev
	})
	u.renderLibrary()
	return u.libTable
}

func (u *ui) renderLibrary() {
	row, _ := u.libTable.GetSelection()
	u.libTable.Clear()
	for c, h := range []string{"Title", "Status", "Progress"} {
		u.libTable.SetCell(0, c, tview.NewTableCell(h).SetTextColor(tcell.ColorYellow).SetSelectable(false).SetExpansion(1))
	}
	for i, it := range u.library {
		u.libTable.SetCell(i+1, 0, tview.NewTableCell(it.Title).SetExpansion(1))
		u.libTable.SetCell(i+1, 1, tview.NewTableCell(it.Status).SetExpansion(1))
		u.libTable.SetCell(i+1, 2, tview.NewTableCell(fmt.Sprintf("%d / %d", it.CurrentChapter, it.TotalChapters)).SetExpansion(1))
	}
	if row < 1 {
		row = 1
	}
	if row > len(u.library) {
		row = len(u.library)
	}
	if len(u.library) > 0 {
		u.libTable.Select(row, 0)
	}
}

func (u *ui) refreshLibrary() {
	go func() {
		var out struct {
			Library []libItem `json:"library"`
			Up      bool      `json:"catalog_available"`
		}
		if _, err := u.call("GET", "/api/library", nil, &out); err != nil {
			u.msg("[red]Could not load library: " + tview.Escape(err.Error()))
			return
		}
		u.app.QueueUpdateDraw(func() {
			u.library = out.Library
			u.renderLibrary()
			if !out.Up {
				u.say("[yellow]Catalog service is down: showing ids and limited info.")
			}
		})
	}()
}

func (u *ui) closeModal() {
	u.pages.RemovePage("modal")
	u.app.SetFocus(u.libTable)
}

func (u *ui) updateForm(idx int) {
	it := u.library[idx]
	statuses := []string{"plan-to-read", "reading", "completed"}
	cur := 0
	for i, s := range statuses {
		if s == it.Status {
			cur = i
		}
	}
	form := tview.NewForm()
	form.AddInputField("Chapter", strconv.Itoa(it.CurrentChapter), 10, nil, nil)
	form.AddDropDown("Status", statuses, cur, nil)
	form.AddButton("Save", func() {
		txt := strings.TrimSpace(form.GetFormItemByLabel("Chapter").(*tview.InputField).GetText())
		n, err := strconv.Atoi(txt)
		if err != nil {
			u.say("[red]Chapter must be a whole number.")
			return
		}
		_, st := form.GetFormItemByLabel("Status").(*tview.DropDown).GetCurrentOption()
		u.closeModal()
		u.saveProgress(it, n, st)
	})
	form.AddButton("Cancel", u.closeModal)
	form.SetCancelFunc(u.closeModal)
	form.SetBorder(true).SetTitle(fmt.Sprintf(" %s (0-%d) ", it.Title, it.TotalChapters))
	u.pages.AddPage("modal", modal(form, 50, 11), true, true)
	u.app.SetFocus(form)
}

func (u *ui) saveProgress(it libItem, chapter int, status string) {
	body := map[string]any{"chapter": chapter}
	if status != it.Status {
		body["status"] = status
	}
	go func() {
		var out struct {
			Entry        libItem `json:"entry"`
			TCPDelivered int     `json:"tcp_delivered"`
		}
		if _, err := u.call("PUT", "/api/library/"+url.PathEscape(it.MangaID)+"/progress", body, &out); err != nil {
			u.msg(errText(err))
			return
		}
		u.app.QueueUpdateDraw(func() {
			for i := range u.library {
				if u.library[i].MangaID == it.MangaID {
					u.library[i].CurrentChapter = out.Entry.CurrentChapter
					u.library[i].Status = out.Entry.Status
					u.library[i].Version = out.Entry.Version
				}
			}
			u.renderLibrary()
			u.say(fmt.Sprintf("[green]Saved chapter %d (v%d). Pushed to %d other session(s) over TCP.",
				out.Entry.CurrentChapter, out.Entry.Version, out.TCPDelivered))
		})
	}()
}

// applyProgress handles a TCP progress_updated event (event loop only).
func (u *ui) applyProgress(id string, chapter int, status string, version int) {
	for i := range u.library {
		if u.library[i].MangaID != id {
			continue
		}
		if version != 0 && version <= u.library[i].Version {
			return // stale or duplicate event
		}
		u.library[i].CurrentChapter = chapter
		if status != "" {
			u.library[i].Status = status
		}
		u.library[i].Version = version
		u.renderLibrary()
		u.say(fmt.Sprintf("[green]Synced from another session: '%s' is now at chapter %d.",
			tview.Escape(u.library[i].Title), chapter))
		return
	}
	u.refreshLibrary() // not in our list yet
}

// ---------------------------------------------------------------- chat ----

func (u *ui) buildChat() tview.Primitive {
	u.chat = tview.NewTextView().SetDynamicColors(true).SetScrollable(true)
	u.chat.SetBorder(true).SetTitle(" Discussion ")
	u.roomInput = tview.NewInputField().SetLabel("Room: ").SetText("general").SetFieldWidth(24)
	u.msgInput = tview.NewInputField().SetLabel("Message: ")

	u.roomInput.SetDoneFunc(func(k tcell.Key) {
		switch k {
		case tcell.KeyEnter:
			u.joinRoom(strings.TrimSpace(u.roomInput.GetText()))
			u.app.SetFocus(u.msgInput)
		case tcell.KeyTab:
			u.app.SetFocus(u.msgInput)
		}
	})
	u.msgInput.SetDoneFunc(func(k tcell.Key) {
		switch k {
		case tcell.KeyEnter:
			if txt := strings.TrimSpace(u.msgInput.GetText()); txt != "" {
				u.sendChat(txt)
			}
			u.msgInput.SetText("")
		case tcell.KeyTab, tcell.KeyBacktab:
			u.app.SetFocus(u.roomInput)
		}
	})
	return tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(u.roomInput, 1, 0, false).
		AddItem(u.chat, 0, 1, false).
		AddItem(u.msgInput, 1, 0, true)
}

func (u *ui) getRoom() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.room
}

func (u *ui) joinRoom(room string) {
	room = strings.ToLower(room)
	if room == "" {
		return
	}
	u.mu.Lock()
	u.room = room
	u.mu.Unlock()
	u.chat.Clear()
	go func() {
		if err := u.wsSend(map[string]string{"type": "join", "room": room}); err != nil {
			u.msg("[red]Could not join room: " + tview.Escape(err.Error()))
		}
	}()
}

func (u *ui) sendChat(text string) {
	room := u.getRoom()
	go func() {
		if err := u.wsSend(map[string]string{"type": "chat", "room": room, "text": text}); err != nil {
			u.msg("[red]Message not sent: " + tview.Escape(err.Error()))
		}
	}()
}

func (u *ui) wsSend(v any) error {
	u.wsMu.Lock()
	defer u.wsMu.Unlock()
	if u.wsConn == nil {
		return errors.New("not connected to chat")
	}
	_ = u.wsConn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	return u.wsConn.WriteJSON(v)
}

func (u *ui) wsLoop() {
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	for {
		u.setNet("ws", "[yellow]connecting")
		u.mu.Lock()
		tok := u.token
		u.mu.Unlock()
		conn, _, err := dialer.Dial(u.wsURL, http.Header{"Authorization": {"Bearer " + tok}})
		if err != nil {
			u.setNet("ws", "[red]down ("+shortErr(err)+")")
			time.Sleep(3 * time.Second)
			continue
		}
		u.wsMu.Lock()
		u.wsConn = conn
		u.wsMu.Unlock()
		u.setNet("ws", "[green]connected")
		_ = u.wsSend(map[string]string{"type": "join", "room": u.getRoom()})

		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var m struct {
				Type string `json:"type"`
				Room string `json:"room"`
				User string `json:"user"`
				Text string `json:"text"`
				Time string `json:"time"`
			}
			if json.Unmarshal(data, &m) != nil {
				continue
			}
			var line string
			switch m.Type {
			case "chat":
				line = fmt.Sprintf("[gray]%s[-] [aqua]%s[-]: %s", m.Time, tview.Escape(m.User), tview.Escape(m.Text))
			case "system":
				line = fmt.Sprintf("[gray]%s * %s", m.Time, tview.Escape(m.Text))
			case "joined":
				line = fmt.Sprintf("[green]--- joined room '%s' ---", tview.Escape(m.Room))
			case "error":
				line = "[red]" + tview.Escape(m.Text)
			default:
				continue
			}
			u.app.QueueUpdateDraw(func() {
				fmt.Fprintln(u.chat, line)
				u.chat.ScrollToEnd()
			})
		}
		conn.Close()
		u.wsMu.Lock()
		u.wsConn = nil
		u.wsMu.Unlock()
		u.setNet("ws", "[red]disconnected (retrying)")
		time.Sleep(2 * time.Second)
	}
}

// --------------------------------------------------------- notifications ----

func (u *ui) buildAlerts() tview.Primitive {
	u.alerts = tview.NewTextView().SetDynamicColors(true).SetScrollable(true)
	u.alerts.SetBorder(true).SetTitle(" Notifications (UDP): s=subscribe  u=unsubscribe ")
	fmt.Fprintln(u.alerts, "[gray]Press 's' to subscribe to new-chapter alerts. UDP is best-effort: a datagram may be lost.")
	u.alerts.SetInputCapture(func(ev *tcell.EventKey) *tcell.EventKey {
		if ev.Key() == tcell.KeyRune {
			switch ev.Rune() {
			case 's':
				u.udpSend("subscribe")
				return nil
			case 'u':
				u.udpSend("unsubscribe")
				return nil
			}
		}
		return ev
	})
	return u.alerts
}

func (u *ui) addAlert(s string, countUnread bool) { // event loop only
	fmt.Fprintf(u.alerts, "[yellow]%s[-] %s\n", time.Now().Format("15:04:05"), s)
	u.alerts.ScrollToEnd()
	if countUnread && u.tab != "alerts" {
		u.unread++
		u.renderHeader()
	}
}

func (u *ui) startUDP() {
	raddr, err := net.ResolveUDPAddr("udp", u.udpAddr)
	if err != nil {
		u.setNet("udp", "[red]bad address")
		return
	}
	conn, err := net.DialUDP("udp", nil, raddr)
	if err != nil {
		u.setNet("udp", "[red]"+shortErr(err))
		return
	}
	u.mu.Lock()
	u.udpConn = conn
	u.mu.Unlock()
	u.setNet("udp", "[yellow]ready, not subscribed")
	go u.udpReader(conn)
}

func (u *ui) udpSend(kind string) {
	u.mu.Lock()
	c, tok := u.udpConn, u.token
	u.mu.Unlock()
	if c == nil {
		u.say("[red]UDP socket is not available.")
		return
	}
	b, _ := json.Marshal(map[string]string{"type": kind, "token": tok})
	if _, err := c.Write(b); err != nil {
		u.say(errText(err))
		return
	}
	u.say("[yellow]" + kind + " datagram sent, waiting for acknowledgement (UDP gives no delivery guarantee)...")
}

func (u *ui) udpReader(conn *net.UDPConn) {
	buf := make([]byte, 2048)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			time.Sleep(500 * time.Millisecond) // e.g. server not running yet
			continue
		}
		var ev struct {
			Type    string `json:"type"`
			MangaID string `json:"manga_id"`
			Title   string `json:"title"`
			Chapter int    `json:"chapter"`
			Error   string `json:"error"`
		}
		if json.Unmarshal(buf[:n], &ev) != nil {
			continue
		}
		switch ev.Type {
		case "subscribed":
			u.mu.Lock()
			u.subscribed = true
			u.mu.Unlock()
			u.setNet("udp", "[green]subscribed")
			u.app.QueueUpdateDraw(func() { u.addAlert("[green]Subscribed to new-chapter alerts.", false) })
		case "unsubscribed":
			u.mu.Lock()
			u.subscribed = false
			u.mu.Unlock()
			u.setNet("udp", "[yellow]ready, not subscribed")
			u.app.QueueUpdateDraw(func() { u.addAlert("Unsubscribed.", false) })
		case "new_chapter":
			title := ev.Title
			if title == "" {
				title = ev.MangaID
			}
			text := fmt.Sprintf("[green]New chapter![-] %s is now at chapter %d", tview.Escape(title), ev.Chapter)
			u.app.QueueUpdateDraw(func() {
				u.addAlert(text, true)
				u.refreshLibrary()
			})
		case "error":
			text := "[red]" + tview.Escape(ev.Error)
			u.app.QueueUpdateDraw(func() { u.addAlert(text, false) })
		}
	}
}

// ------------------------------------------------------------------ TCP ----

func (u *ui) tcpLoop() {
	for {
		u.setNet("tcp", "[yellow]connecting")
		conn, err := net.DialTimeout("tcp", u.tcpAddr, 3*time.Second)
		if err != nil {
			u.setNet("tcp", "[red]down ("+shortErr(err)+")")
			time.Sleep(3 * time.Second)
			continue
		}
		u.runTCP(conn)
		conn.Close()
		u.mu.Lock()
		u.session = ""
		u.mu.Unlock()
		u.setNet("tcp", "[red]disconnected (retrying)")
		time.Sleep(2 * time.Second)
	}
}

func (u *ui) runTCP(conn net.Conn) {
	u.mu.Lock()
	tok := u.token
	u.mu.Unlock()
	b, _ := json.Marshal(map[string]string{"type": "auth", "token": tok})
	if _, err := conn.Write(append(b, '\n')); err != nil { // '\n' = message delimiter
		return
	}
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 4096), 64*1024)
	for sc.Scan() {
		var ev struct {
			Type    string `json:"type"`
			Session string `json:"session"`
			MangaID string `json:"manga_id"`
			Chapter int    `json:"chapter"`
			Status  string `json:"status"`
			Version int    `json:"version"`
			Error   string `json:"error"`
		}
		if json.Unmarshal(sc.Bytes(), &ev) != nil {
			continue
		}
		switch ev.Type {
		case "auth_ok":
			u.mu.Lock()
			u.session = ev.Session
			u.mu.Unlock()
			id := ev.Session
			if len(id) > 6 {
				id = id[:6]
			}
			u.setNet("tcp", "[green]connected (session "+id+")")
		case "progress_updated":
			u.app.QueueUpdateDraw(func() { u.applyProgress(ev.MangaID, ev.Chapter, ev.Status, ev.Version) })
		case "error":
			u.msg("[red]TCP: " + tview.Escape(ev.Error))
			return
		}
	}
}

// ---------------------------------------------------------- status/help ----

func (u *ui) buildInfo() tview.Primitive {
	u.info = tview.NewTextView().SetDynamicColors(true)
	u.info.SetBorder(true).SetTitle(" Connection Status / Help ")
	return u.info
}

func (u *ui) setNet(which, val string) {
	u.mu.Lock()
	switch which {
	case "http":
		u.httpSt = val
	case "tcp":
		u.tcpSt = val
	case "udp":
		u.udpSt = val
	case "ws":
		u.wsSt = val
	}
	u.mu.Unlock()
	go u.app.QueueUpdateDraw(u.refreshInfo) // async: setNet is also called from the event loop (startUDP)
}

func (u *ui) refreshInfo() {
	if u.info == nil {
		return
	}
	u.mu.Lock()
	h, t, d, w, sess := u.httpSt, u.tcpSt, u.udpSt, u.wsSt, u.session
	u.mu.Unlock()
	u.info.SetText(fmt.Sprintf(`[yellow]Connections[-]
  HTTP      %s[-]   %s
  TCP       %s[-]   %s
  UDP       %s[-]   %s
  WebSocket %s[-]   %s
  TCP session id: %s

[yellow]Keys[-]
  F1-F5            switch screens (Browse / Library / Discussion / Alerts / Status)
  Browse           type / to search, Enter adds the selected manga, R releases a chapter (admin)
  Library          Enter edits chapter + status, r refreshes
  Discussion       Enter in 'Room' joins a room, Tab moves between room and message
  Alerts           s subscribes, u unsubscribes to UDP new-chapter alerts
  Ctrl-C           quit

[gray]Backend: %s  TCP: %s  UDP: %s  WS: %s`,
		h, u.httpBase, t, u.tcpAddr, d, u.udpAddr, w, u.wsURL, sess,
		u.httpBase, u.tcpAddr, u.udpAddr, u.wsURL))
}

func (u *ui) healthLoop() {
	for {
		if _, err := u.call("GET", "/api/health", nil, nil); err != nil {
			u.setNet("http", "[red]down")
		} else {
			u.setNet("http", "[green]ok")
		}
		time.Sleep(3 * time.Second)
	}
}

func shortErr(err error) string {
	s := err.Error()
	if len(s) > 60 {
		s = s[len(s)-60:]
	}
	return tview.Escape(s)
}
