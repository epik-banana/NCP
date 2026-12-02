package backend

import (
	"database/sql"

	"github.com/gin-gonic/gin"
)

// App holds every dependency of the Gin backend.
type App struct {
	DB        *sql.DB
	Auth      *Auth
	Catalog   *CatalogClient
	TCP       *TCPHub
	UDP       *UDPHub
	WS        *WSHub
	AdminUser string // a user who registers with this name becomes admin
}

// Router builds the Gin engine with all REST routes plus /ws.
func (a *App) Router() *gin.Engine {
	r := gin.Default()
	api := r.Group("/api")

	api.GET("/health", a.health)
	api.POST("/auth/register", a.register)
	api.POST("/auth/login", a.login)
	api.GET("/manga", a.searchManga)
	api.GET("/manga/:id", a.getManga)

	authed := api.Group("", a.requireAuth())
	authed.GET("/library", a.listLibrary)
	authed.POST("/library", a.addLibrary)
	authed.PUT("/library/:mangaId/progress", a.updateProgress)
	authed.POST("/admin/manga/:id/release", a.releaseChapter)

	r.GET("/ws", a.handleWS)
	return r
}
