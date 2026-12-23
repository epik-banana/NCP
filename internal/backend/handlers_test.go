package backend

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc"

	pb "mangahub/catalogpb"
	"mangahub/internal/catalogstore"
)

// testEnv is a full backend wired to a REAL gRPC catalog server (real TCP
// socket, real SQLite files in temp dirs), so tests exercise HTTP -> gRPC.
type testEnv struct {
	url     string
	tcpAddr string
	app     *App
	grpcSrv *grpc.Server
}

func newEnv(t *testing.T) *testEnv {
	t.Helper()
	gin.SetMode(gin.TestMode)

	cat, err := catalogstore.Open(filepath.Join(t.TempDir(), "catalog.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterCatalogServiceServer(gs, cat)
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	client, err := NewCatalogClient(lis.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })

	db, err := OpenDB(filepath.Join(t.TempDir(), "backend.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	auth := NewAuth("test-secret")
	verify := func(tok string) (int64, error) {
		c, err := auth.Parse(tok)
		if err != nil {
			return 0, err
		}
		return c.UID, nil
	}
	app := &App{
		DB: db, Auth: auth, Catalog: client,
		TCP: NewTCPHub(verify), UDP: NewUDPHub(verify), WS: NewWSHub(),
		AdminUser: "admin",
	}

	tl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go app.TCP.Serve(tl)
	t.Cleanup(func() { tl.Close() })

	srv := httptest.NewServer(app.Router())
	t.Cleanup(srv.Close)
	return &testEnv{url: srv.URL, tcpAddr: tl.Addr().String(), app: app, grpcSrv: gs}
}

// request sends a JSON request and decodes a JSON object response (nil if the
// body is not an object).
func request(t *testing.T, base, method, path, token string, headers map[string]string, body any) (int, map[string]any) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, base+path, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(data, &out)
	return resp.StatusCode, out
}

func (e *testEnv) do(t *testing.T, method, path, token string, body any) (int, map[string]any) {
	return request(t, e.url, method, path, token, nil, body)
}

// account registers and logs in a user and returns the JWT.
func (e *testEnv) account(t *testing.T, name string) string {
	t.Helper()
	creds := map[string]string{"username": name, "password": "secret123"}
	if code, _ := e.do(t, "POST", "/api/auth/register", "", creds); code != http.StatusCreated {
		t.Fatalf("register %s: status %d", name, code)
	}
	code, out := e.do(t, "POST", "/api/auth/login", "", creds)
	tok, _ := out["token"].(string)
	if code != http.StatusOK || tok == "" {
		t.Fatalf("login %s: status %d body %v", name, code, out)
	}
	return tok
}

func num(v any) int { f, _ := v.(float64); return int(f) }

// ---------- F01: accounts ----------

func TestRegisterLoginValidation(t *testing.T) {
	e := newEnv(t)
	good := map[string]string{"username": "alice", "password": "secret123"}

	if code, _ := e.do(t, "POST", "/api/auth/register", "", good); code != http.StatusCreated {
		t.Fatalf("register: want 201, got %d", code)
	}
	// Duplicate (usernames are case-insensitive).
	dup := map[string]string{"username": "ALICE", "password": "secret123"}
	if code, _ := e.do(t, "POST", "/api/auth/register", "", dup); code != http.StatusConflict {
		t.Fatalf("duplicate: want 409, got %d", code)
	}
	for name, body := range map[string]map[string]string{
		"bad username":   {"username": "a b", "password": "secret123"},
		"short username": {"username": "ab", "password": "secret123"},
		"short password": {"username": "bobby", "password": "123"},
	} {
		if code, _ := e.do(t, "POST", "/api/auth/register", "", body); code != http.StatusBadRequest {
			t.Fatalf("%s: want 400, got %d", name, code)
		}
	}
	// Login: wrong password and unknown user are both 401.
	if code, _ := e.do(t, "POST", "/api/auth/login", "", map[string]string{"username": "alice", "password": "wrongpass"}); code != http.StatusUnauthorized {
		t.Fatalf("wrong password: want 401, got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/auth/login", "", map[string]string{"username": "nobody", "password": "secret123"}); code != http.StatusUnauthorized {
		t.Fatalf("unknown user: want 401, got %d", code)
	}
	if code, out := e.do(t, "POST", "/api/auth/login", "", good); code != http.StatusOK || out["token"] == "" {
		t.Fatalf("login: want 200 + token, got %d %v", code, out)
	}
}

func TestUnauthorizedAccess(t *testing.T) {
	e := newEnv(t)
	forged, _ := NewAuth("another-secret").Issue(1, "mallory", true)

	cases := []struct{ name, method, path, token string }{
		{"no token", "GET", "/api/library", ""},
		{"garbage token", "GET", "/api/library", "garbage"},
		{"token signed with another secret", "GET", "/api/library", forged},
		{"add without token", "POST", "/api/library", ""},
		{"progress without token", "PUT", "/api/library/one-piece/progress", ""},
		{"admin release without token", "POST", "/api/admin/manga/one-piece/release", ""},
	}
	for _, c := range cases {
		if code, _ := e.do(t, c.method, c.path, c.token, map[string]any{}); code != http.StatusUnauthorized {
			t.Errorf("%s: want 401, got %d", c.name, code)
		}
	}
}

// ---------- F02: discovery (HTTP -> gRPC) ----------

func TestSearchAndDetailsThroughGRPC(t *testing.T) {
	e := newEnv(t)

	code, out := e.do(t, "GET", "/api/manga?q=one%20piece", "", nil)
	list, _ := out["manga"].([]any)
	if code != http.StatusOK || len(list) != 1 {
		t.Fatalf("search 'one piece': want 1 result, got %d %v", code, out)
	}
	code, out = e.do(t, "GET", "/api/manga?q=zzzz-no-such-title", "", nil)
	list, ok := out["manga"].([]any)
	if code != http.StatusOK || !ok || len(list) != 0 {
		t.Fatalf("empty search must be 200 with []: got %d %v", code, out)
	}
	if code, out = e.do(t, "GET", "/api/manga/one-piece", "", nil); code != http.StatusOK || out["title"] != "One Piece" {
		t.Fatalf("details: got %d %v", code, out)
	}
	if code, _ = e.do(t, "GET", "/api/manga/does-not-exist", "", nil); code != http.StatusNotFound {
		t.Fatalf("unknown id: want 404 (gRPC NotFound), got %d", code)
	}
}

func TestCatalogDownGivesControlledError(t *testing.T) {
	e := newEnv(t)
	tok := e.account(t, "alice")
	if code, _ := e.do(t, "POST", "/api/library", tok, map[string]string{"manga_id": "naruto"}); code != http.StatusCreated {
		t.Fatalf("add: got %d", code)
	}

	e.grpcSrv.Stop() // the catalog process "crashes"

	start := time.Now()
	code, out := e.do(t, "GET", "/api/manga?q=naruto", "", nil)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("catalog down: want 503, got %d %v", code, out)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("request hung for %s; the gRPC deadline should bound it", d)
	}
	// The backend itself and its own database keep working.
	if code, _ := e.do(t, "GET", "/api/health", "", nil); code != http.StatusOK {
		t.Fatalf("health: got %d", code)
	}
	code, out = e.do(t, "GET", "/api/library", tok, nil)
	if code != http.StatusOK || out["catalog_available"] != false {
		t.Fatalf("library should degrade gracefully: %d %v", code, out)
	}
}

// ---------- F03: library, progress, isolation ----------

func TestLibraryIsolationBetweenUsers(t *testing.T) {
	e := newEnv(t)
	alice, bob := e.account(t, "alice"), e.account(t, "bob")

	if code, _ := e.do(t, "POST", "/api/library", alice, map[string]string{"manga_id": "naruto"}); code != http.StatusCreated {
		t.Fatalf("add: got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/library", alice, map[string]string{"manga_id": "naruto"}); code != http.StatusConflict {
		t.Fatalf("duplicate add: want 409, got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/library", alice, map[string]string{"manga_id": "does-not-exist"}); code != http.StatusNotFound {
		t.Fatalf("unknown manga: want 404, got %d", code)
	}
	_, out := e.do(t, "GET", "/api/library", bob, nil)
	if lib, _ := out["library"].([]any); len(lib) != 0 {
		t.Fatalf("bob must not see alice's library: %v", out)
	}
	// Bob cannot edit alice's entry: identity comes from the JWT only.
	if code, _ := e.do(t, "PUT", "/api/library/naruto/progress", bob, map[string]any{"chapter": 1}); code != http.StatusNotFound {
		t.Fatalf("bob editing alice's entry: want 404, got %d", code)
	}
	_, out = e.do(t, "GET", "/api/library", alice, nil)
	if lib, _ := out["library"].([]any); len(lib) != 1 {
		t.Fatalf("alice should have 1 entry: %v", out)
	}
}

func TestProgressValidationAndAutoStatus(t *testing.T) {
	e := newEnv(t)
	tok := e.account(t, "alice")
	e.do(t, "POST", "/api/library", tok, map[string]string{"manga_id": "one-piece"}) // 1120 chapters in seed
	path := "/api/library/one-piece/progress"

	bad := []struct {
		name string
		body map[string]any
	}{
		{"above total_chapters", map[string]any{"chapter": 99999}},
		{"negative", map[string]any{"chapter": -1}},
		{"empty body", map[string]any{}},
		{"unknown status", map[string]any{"status": "bogus"}},
	}
	for _, c := range bad {
		if code, _ := e.do(t, "PUT", path, tok, c.body); code != http.StatusBadRequest {
			t.Errorf("%s: want 400, got %d", c.name, code)
		}
	}
	if code, _ := e.do(t, "PUT", "/api/library/nope/progress", tok, map[string]any{"chapter": 1}); code != http.StatusNotFound {
		t.Errorf("not in library: want 404, got %d", code)
	}

	code, out := e.do(t, "PUT", path, tok, map[string]any{"chapter": 5})
	entry, _ := out["entry"].(map[string]any)
	if code != http.StatusOK || num(entry["current_chapter"]) != 5 || entry["status"] != "reading" || num(entry["version"]) != 2 {
		t.Fatalf("valid update: got %d %v", code, out)
	}
	_, out = e.do(t, "PUT", path, tok, map[string]any{"chapter": 1120})
	entry, _ = out["entry"].(map[string]any)
	if entry["status"] != "completed" || num(entry["version"]) != 3 {
		t.Fatalf("last chapter should complete the entry with version 3: %v", out)
	}
}

func TestConcurrentProgressUpdatesKeepVersionMonotonic(t *testing.T) {
	e := newEnv(t)
	tok := e.account(t, "alice")
	e.do(t, "POST", "/api/library", tok, map[string]string{"manga_id": "naruto"})

	const n = 20
	var wg sync.WaitGroup
	for i := 1; i <= n; i++ {
		wg.Add(1)
		go func(ch int) {
			defer wg.Done()
			code, _ := request(t, e.url, "PUT", "/api/library/naruto/progress", tok, nil, map[string]any{"chapter": ch})
			if code != http.StatusOK {
				t.Errorf("concurrent update to chapter %d: got %d", ch, code)
			}
		}(i)
	}
	wg.Wait()

	_, out := e.do(t, "GET", "/api/library", tok, nil)
	lib, _ := out["library"].([]any)
	if len(lib) != 1 {
		t.Fatalf("expected 1 entry, got %v", out)
	}
	if v := num(lib[0].(map[string]any)["version"]); v != n+1 {
		t.Fatalf("after %d concurrent updates version must be %d, got %d", n, n+1, v)
	}
}

// F03 end-to-end: HTTP update -> SQLite -> TCP push to the user's OTHER
// session only (not the originating session, not another user).
func TestProgressPushedOverTCPToOtherSessionsOnly(t *testing.T) {
	e := newEnv(t)
	alice, bob := e.account(t, "alice"), e.account(t, "bob")
	e.do(t, "POST", "/api/library", alice, map[string]string{"manga_id": "naruto"})

	a, ra, sessA := dialTCP(t, e.tcpAddr, alice) // the session that makes the update
	b, rb, _ := dialTCP(t, e.tcpAddr, alice)     // second session, same user
	c, rc, _ := dialTCP(t, e.tcpAddr, bob)       // different user

	code, out := request(t, e.url, "PUT", "/api/library/naruto/progress", alice,
		map[string]string{"X-Session-ID": sessA}, map[string]any{"chapter": 12})
	if code != http.StatusOK || num(out["tcp_delivered"]) != 1 {
		t.Fatalf("update: want 200 and tcp_delivered=1, got %d %v", code, out)
	}

	_ = b.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := rb.ReadString('\n')
	if err != nil || !strings.Contains(line, "progress_updated") || !strings.Contains(line, `"chapter":12`) {
		t.Fatalf("second session did not get the event: %v %q", err, line)
	}
	_ = a.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err := ra.ReadString('\n'); err == nil {
		t.Fatal("originating session must not receive its own event")
	}
	_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err := rc.ReadString('\n'); err == nil {
		t.Fatal("another user received a private event")
	}
}

// ---------- F04: admin release (HTTP -> gRPC UpdateChapters -> UDP) ----------

func TestAdminReleaseThroughGRPC(t *testing.T) {
	e := newEnv(t)
	user := e.account(t, "alice")
	admin := e.account(t, "admin") // AdminUser: this name becomes admin

	if code, _ := e.do(t, "POST", "/api/admin/manga/one-piece/release", user, map[string]any{}); code != http.StatusForbidden {
		t.Fatalf("normal user: want 403, got %d", code)
	}
	code, out := e.do(t, "POST", "/api/admin/manga/one-piece/release", admin, map[string]any{})
	m, _ := out["manga"].(map[string]any)
	if code != http.StatusOK || num(m["total_chapters"]) != 1121 || num(out["udp_sent"]) != 0 {
		t.Fatalf("release: want 200, chapters 1121, udp_sent 0 (no subscribers): got %d %v", code, out)
	}
	// The catalog (source of truth) really changed.
	_, out = e.do(t, "GET", "/api/manga/one-piece", "", nil)
	if num(out["total_chapters"]) != 1121 {
		t.Fatalf("catalog not updated: %v", out)
	}
	// total_chapters may never decrease (gRPC InvalidArgument -> HTTP 400).
	if code, _ = e.do(t, "POST", "/api/admin/manga/one-piece/release", admin, map[string]any{"chapter": 5}); code != http.StatusBadRequest {
		t.Fatalf("decreasing chapters: want 400, got %d", code)
	}
	if code, _ = e.do(t, "POST", "/api/admin/manga/nope/release", admin, map[string]any{}); code != http.StatusNotFound {
		t.Fatalf("unknown manga: want 404, got %d", code)
	}
}

// ---------- persistence ----------

func TestAccountsSurviveBackendRestart(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path := filepath.Join(t.TempDir(), "backend.db")
	creds := map[string]string{"username": "alice", "password": "secret123"}

	db1, err := OpenDB(path)
	if err != nil {
		t.Fatal(err)
	}
	srv1 := httptest.NewServer((&App{DB: db1, Auth: NewAuth("s")}).Router())
	if code, _ := request(t, srv1.URL, "POST", "/api/auth/register", "", nil, creds); code != http.StatusCreated {
		t.Fatalf("register: got %d", code)
	}
	if _, err := db1.Exec(`INSERT INTO user_library(user_id,manga_id,status,current_chapter,updated_at,version) VALUES(1,'naruto','reading',7,?,1)`, now()); err != nil {
		t.Fatal(err)
	}
	srv1.Close()
	db1.Close() // "stop the backend"

	db2, err := OpenDB(path) // "start the backend again"
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	srv2 := httptest.NewServer((&App{DB: db2, Auth: NewAuth("s")}).Router())
	defer srv2.Close()

	if code, out := request(t, srv2.URL, "POST", "/api/auth/login", "", nil, creds); code != http.StatusOK || out["username"] != "alice" {
		t.Fatalf("login after restart: got %d %v", code, out)
	}
	var ch int
	if err := db2.QueryRow(`SELECT current_chapter FROM user_library WHERE user_id=1 AND manga_id='naruto'`).Scan(&ch); err != nil || ch != 7 {
		t.Fatalf("library row lost after restart: %v ch=%d", err, ch)
	}
}
