package backend

import (
	"errors"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

// Claims are the JWT claims issued at login.
type Claims struct {
	UID      int64  `json:"uid"`
	Username string `json:"username"`
	Admin    bool   `json:"admin"`
	jwt.RegisteredClaims
}

// Auth issues and verifies JWTs (HS256).
type Auth struct{ secret []byte }

func NewAuth(secret string) *Auth { return &Auth{secret: []byte(secret)} }

func (a *Auth) Issue(uid int64, username string, admin bool) (string, error) {
	c := Claims{
		UID: uid, Username: username, Admin: admin,
		RegisteredClaims: jwt.RegisteredClaims{
			IssuedAt:  jwt.NewNumericDate(time.Now()),
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(24 * time.Hour)),
		},
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString(a.secret)
}

func (a *Auth) Parse(tok string) (*Claims, error) {
	c := &Claims{}
	t, err := jwt.ParseWithClaims(tok, c, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, errors.New("unexpected signing method")
		}
		return a.secret, nil
	})
	if err != nil || !t.Valid {
		return nil, errors.New("invalid or expired token")
	}
	return c, nil
}

// requireAuth rejects requests without a valid Bearer token (401).
func (a *App) requireAuth() gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.GetHeader("Authorization")
		tok := strings.TrimPrefix(h, "Bearer ")
		if h == "" || tok == h {
			fail(c, 401, "missing bearer token")
			return
		}
		cl, err := a.Auth.Parse(tok)
		if err != nil {
			fail(c, 401, "invalid or expired token")
			return
		}
		c.Set("claims", cl)
		c.Next()
	}
}

func claims(c *gin.Context) *Claims {
	v, _ := c.Get("claims")
	cl, _ := v.(*Claims)
	return cl
}
