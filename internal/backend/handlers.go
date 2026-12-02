package backend

import (
	"database/sql"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/gin-gonic/gin"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "mangahub/catalogpb"
)

var usernameRe = regexp.MustCompile(`^[A-Za-z0-9_]{3,32}$`)

var validStatuses = map[string]bool{"plan-to-read": true, "reading": true, "completed": true}

// Manga is the JSON shape returned to clients.
type Manga struct {
	ID            string   `json:"id"`
	Title         string   `json:"title"`
	Author        string   `json:"author"`
	Genres        []string `json:"genres"`
	Status        string   `json:"status"`
	TotalChapters int      `json:"total_chapters"`
	Description   string   `json:"description"`
}

func toManga(m *pb.Manga) Manga {
	g := m.GetGenres()
	if g == nil {
		g = []string{}
	}
	return Manga{m.GetId(), m.GetTitle(), m.GetAuthor(), g, m.GetStatus(), int(m.GetTotalChapters()), m.GetDescription()}
}

type libraryItem struct {
	MangaID        string `json:"manga_id"`
	Title          string `json:"title"`
	Status         string `json:"status"`
	CurrentChapter int    `json:"current_chapter"`
	TotalChapters  int    `json:"total_chapters"`
	UpdatedAt      string `json:"updated_at"`
	Version        int    `json:"version"`
}

func fail(c *gin.Context, code int, msg string) {
	c.AbortWithStatusJSON(code, gin.H{"error": msg})
}

func isUnavailable(err error) bool {
	code := status.Code(err)
	return code == codes.Unavailable || code == codes.DeadlineExceeded
}

// catalogError maps a gRPC status to an HTTP status (404/400/503/502).
func catalogError(c *gin.Context, err error) {
	st, _ := status.FromError(err)
	switch st.Code() {
	case codes.NotFound:
		fail(c, http.StatusNotFound, st.Message())
	case codes.InvalidArgument:
		fail(c, http.StatusBadRequest, st.Message())
	case codes.Unavailable, codes.DeadlineExceeded:
		fail(c, http.StatusServiceUnavailable, "catalog service unavailable, try again later")
	default:
		fail(c, http.StatusBadGateway, "catalog error: "+st.Message())
	}
}

func (a *App) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// ---------- F01: accounts ----------

type credentials struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

func (a *App) register(c *gin.Context) {
	var req credentials
	if err := c.ShouldBindJSON(&req); err != nil {
		fail(c, http.StatusBadRequest, "invalid JSON body")
		return
	}
	req.Username = strings.TrimSpace(req.Username)
	if !usernameRe.MatchString(req.Username) {
		fail(c, http.StatusBadRequest, "username must be 3-32 characters: letters, digits, underscore")
		return
	}
	if len(req.Password) < 6 || len(req.Password) > 72 {
		fail(c, http.StatusBadRequest, "password must be 6-72 characters")
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		fail(c, http.StatusInternalServerError, "could not hash password")
		return
	}
	admin := 0
	if strings.EqualFold(req.Username, a.AdminUser) {
		admin = 1
	}
	res, err := a.DB.Exec(`INSERT INTO users(username,password_hash,is_admin,created_at) VALUES(?,?,?,?)`,
		req.Username, string(hash), admin, now())
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE") {
			fail(c, http.StatusConflict, "username already taken")
			return
		}
		fail(c, http.StatusInternalServerError, "database error")
		return
	}
	id, _ := res.LastInsertId()
	c.JSON(http.StatusCreated, gin.H{"id": id, "username": req.Username})
}

func (a *App) login(c *gin.Context) {
	var req credentials
	if err := c.ShouldBindJSON(&req); err != nil {
		fail(c, http.StatusBadRequest, "invalid JSON body")
		return
	}
	var id int64
	var username, hash string
	var admin int
	err := a.DB.QueryRow(`SELECT id,username,password_hash,is_admin FROM users WHERE username = ?`,
		strings.TrimSpace(req.Username)).Scan(&id, &username, &hash, &admin)
	if err != nil || bcrypt.CompareHashAndPassword([]byte(hash), []byte(req.Password)) != nil {
		fail(c, http.StatusUnauthorized, "invalid username or password")
		return
	}
	tok, err := a.Auth.Issue(id, username, admin == 1)
	if err != nil {
		fail(c, http.StatusInternalServerError, "could not issue token")
		return
	}
	c.JSON(http.StatusOK, gin.H{"token": tok, "username": username, "is_admin": admin == 1})
}

// ---------- F02: discovery (HTTP -> gRPC) ----------

func (a *App) searchManga(c *gin.Context) {
	list, err := a.Catalog.Search(c.Request.Context(), c.Query("q"))
	if err != nil {
		catalogError(c, err)
		return
	}
	out := make([]Manga, 0, len(list))
	for _, m := range list {
		out = append(out, toManga(m))
	}
	c.JSON(http.StatusOK, gin.H{"manga": out})
}

func (a *App) getManga(c *gin.Context) {
	m, err := a.Catalog.Get(c.Request.Context(), c.Param("id"))
	if err != nil {
		catalogError(c, err)
		return
	}
	c.JSON(http.StatusOK, toManga(m))
}

// ---------- F03: library and progress ----------

func (a *App) listLibrary(c *gin.Context) {
	uid := claims(c).UID
	rows, err := a.DB.Query(`SELECT manga_id,status,current_chapter,updated_at,version
		FROM user_library WHERE user_id = ? ORDER BY updated_at DESC, manga_id`, uid)
	if err != nil {
		fail(c, http.StatusInternalServerError, "database error")
		return
	}
	items := []libraryItem{}
	for rows.Next() {
		var it libraryItem
		if err := rows.Scan(&it.MangaID, &it.Status, &it.CurrentChapter, &it.UpdatedAt, &it.Version); err != nil {
			rows.Close()
			fail(c, http.StatusInternalServerError, "database error")
			return
		}
		items = append(items, it)
	}
	rows.Close()

	// Enrich with titles from the catalog; stop at the first outage.
	catalogUp := true
	for i := range items {
		items[i].Title = items[i].MangaID
		if !catalogUp {
			continue
		}
		m, err := a.Catalog.Get(c.Request.Context(), items[i].MangaID)
		if err != nil {
			if isUnavailable(err) {
				catalogUp = false
			}
			continue
		}
		items[i].Title = m.Title
		items[i].TotalChapters = int(m.TotalChapters)
	}
	c.JSON(http.StatusOK, gin.H{"library": items, "catalog_available": catalogUp})
}

func (a *App) addLibrary(c *gin.Context) {
	uid := claims(c).UID
	var req struct {
		MangaID string `json:"manga_id"`
		Status  string `json:"status"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || strings.TrimSpace(req.MangaID) == "" {
		fail(c, http.StatusBadRequest, "manga_id is required")
		return
	}
	if req.Status == "" {
		req.Status = "plan-to-read"
	}
	if !validStatuses[req.Status] {
		fail(c, http.StatusBadRequest, "status must be plan-to-read, reading or completed")
		return
	}
	m, err := a.Catalog.Get(c.Request.Context(), req.MangaID)
	if err != nil {
		catalogError(c, err)
		return
	}
	ts := now()
	_, err = a.DB.Exec(`INSERT INTO user_library(user_id,manga_id,status,current_chapter,updated_at,version) VALUES(?,?,?,0,?,1)`,
		uid, m.Id, req.Status, ts)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE") {
			fail(c, http.StatusConflict, "manga already in your library")
			return
		}
		fail(c, http.StatusInternalServerError, "database error")
		return
	}
	c.JSON(http.StatusCreated, libraryItem{
		MangaID: m.Id, Title: m.Title, Status: req.Status, CurrentChapter: 0,
		TotalChapters: int(m.TotalChapters), UpdatedAt: ts, Version: 1,
	})
}

func (a *App) updateProgress(c *gin.Context) {
	uid := claims(c).UID // identity comes from the verified JWT only
	mangaID := c.Param("mangaId")
	var req struct {
		Chapter *int    `json:"chapter"`
		Status  *string `json:"status"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || (req.Chapter == nil && req.Status == nil) {
		fail(c, http.StatusBadRequest, "provide chapter and/or status")
		return
	}
	if req.Status != nil && !validStatuses[*req.Status] {
		fail(c, http.StatusBadRequest, "status must be plan-to-read, reading or completed")
		return
	}

	var curCh int
	var curStatus string
	err := a.DB.QueryRow(`SELECT current_chapter,status FROM user_library WHERE user_id = ? AND manga_id = ?`,
		uid, mangaID).Scan(&curCh, &curStatus)
	if err == sql.ErrNoRows {
		fail(c, http.StatusNotFound, "manga is not in your library")
		return
	} else if err != nil {
		fail(c, http.StatusInternalServerError, "database error")
		return
	}

	newCh, newStatus, total := curCh, curStatus, 0
	if req.Chapter != nil {
		m, err := a.Catalog.Get(c.Request.Context(), mangaID)
		if err != nil {
			catalogError(c, err)
			return
		}
		total = int(m.TotalChapters)
		if *req.Chapter < 0 || *req.Chapter > total {
			fail(c, http.StatusBadRequest, fmt.Sprintf("chapter must be between 0 and %d", total))
			return
		}
		newCh = *req.Chapter
	}
	if req.Status != nil {
		newStatus = *req.Status
	} else if req.Chapter != nil { // sensible automatic status
		if total > 0 && newCh == total {
			newStatus = "completed"
		} else if newCh > 0 && curStatus == "plan-to-read" {
			newStatus = "reading"
		}
	}

	ts := now()
	var version int
	err = a.DB.QueryRow(`UPDATE user_library SET current_chapter = ?, status = ?, updated_at = ?, version = version + 1
		WHERE user_id = ? AND manga_id = ? RETURNING version`, newCh, newStatus, ts, uid, mangaID).Scan(&version)
	if err != nil {
		fail(c, http.StatusInternalServerError, "database error")
		return
	}

	// Only after the DB write succeeded: push to the user's OTHER sessions.
	delivered := a.TCP.Publish(uid, c.GetHeader("X-Session-ID"), gin.H{
		"type": "progress_updated", "manga_id": mangaID,
		"chapter": newCh, "status": newStatus, "version": version,
	})
	c.JSON(http.StatusOK, gin.H{
		"entry": libraryItem{MangaID: mangaID, Title: mangaID, Status: newStatus, CurrentChapter: newCh,
			TotalChapters: total, UpdatedAt: ts, Version: version},
		"tcp_delivered": delivered,
	})
}

// ---------- F04: admin chapter release (HTTP -> gRPC -> UDP) ----------

func (a *App) releaseChapter(c *gin.Context) {
	if !claims(c).Admin {
		fail(c, http.StatusForbidden, "admin only")
		return
	}
	id := c.Param("id")
	var req struct {
		Chapter *int `json:"chapter"`
	}
	_ = c.ShouldBindJSON(&req) // body is optional

	cur, err := a.Catalog.Get(c.Request.Context(), id)
	if err != nil {
		catalogError(c, err)
		return
	}
	next := int(cur.TotalChapters) + 1
	if req.Chapter != nil {
		next = *req.Chapter
	}
	updated, err := a.Catalog.UpdateChapters(c.Request.Context(), id, int32(next))
	if err != nil {
		catalogError(c, err)
		return
	}
	sent := a.UDP.Broadcast(gin.H{
		"type": "new_chapter", "manga_id": id, "title": updated.Title, "chapter": updated.TotalChapters,
	})
	c.JSON(http.StatusOK, gin.H{"manga": toManga(updated), "udp_sent": sent})
}
