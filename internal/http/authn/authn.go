package authn

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/alexedwards/scs/v2"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/auth"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type cachedAuthUser struct {
	principal auth.Principal
	expiresAt time.Time
}

type authUserCache struct {
	mu      sync.RWMutex
	entries map[int64]cachedAuthUser
	gen     uint64
	ttl     time.Duration
}

// defaultAuthUserCache caches active auth_user rows for a short window in-process.
// Local mutations invalidate immediately via InvalidateUser; multi-replica
// deployments have a bounded <=5s staleness window for role/deletion changes.
var defaultAuthUserCache = &authUserCache{
	entries: make(map[int64]cachedAuthUser, 32),
	ttl:     5 * time.Second,
}

// InvalidateUser removes a user from the in-process auth lookup cache and
// advances the invalidation generation so in-flight reads started before the
// mutation cannot repopulate stale user data.
func InvalidateUser(userID int64) {
	if userID <= 0 {
		return
	}
	defaultAuthUserCache.mu.Lock()
	defaultAuthUserCache.gen++
	delete(defaultAuthUserCache.entries, userID)
	defaultAuthUserCache.mu.Unlock()
}

func (c *authUserCache) currentGen() uint64 {
	c.mu.RLock()
	g := c.gen
	c.mu.RUnlock()
	return g
}

func (c *authUserCache) get(userID int64) (auth.Principal, bool) {
	now := time.Now()
	c.mu.RLock()
	entry, ok := c.entries[userID]
	c.mu.RUnlock()
	if !ok || now.After(entry.expiresAt) {
		return auth.Principal{}, false
	}
	return entry.principal, true
}

func (c *authUserCache) set(userID int64, p auth.Principal, expectedGen uint64) {
	c.mu.Lock()
	if c.gen != expectedGen {
		c.mu.Unlock()
		return
	}
	if len(c.entries) >= 2048 {
		now := time.Now()
		for k, v := range c.entries {
			if now.After(v.expiresAt) {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= 2048 {
			clear(c.entries)
		}
	}
	c.entries[userID] = cachedAuthUser{
		principal: p,
		expiresAt: time.Now().Add(c.ttl),
	}
	c.mu.Unlock()
}

const (
	ContextKeyPrincipal    = "auth_principal"
	ContextKeyRequiredRole = "auth_required_role"

	SessionKeyUserID = "auth_user_id"
)

func PrincipalFromContext(c *echo.Context) (auth.Principal, bool) {
	p, ok := c.Get(ContextKeyPrincipal).(auth.Principal)
	return p, ok
}

func LoadPrincipal(ctx *echo.Context, sessions *scs.SessionManager, q *gen.Queries) (auth.Principal, bool, error) {
	userID := sessions.GetInt64(ctx.Request().Context(), SessionKeyUserID)
	if userID <= 0 {
		return auth.Principal{}, false, nil
	}

	user, err := q.GetAuthUser(ctx.Request().Context(), userID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			_ = sessions.Destroy(ctx.Request().Context())
			return auth.Principal{}, false, nil
		}
		return auth.Principal{}, false, err
	}
	if !user.IsActive {
		_ = sessions.Destroy(ctx.Request().Context())
		return auth.Principal{}, false, nil
	}

	return auth.Principal{
		UserID: user.ID,
		Email:  user.Email,
		Role:   user.Role,
	}, true, nil
}

func RequireAuth(sessions *scs.SessionManager, q *gen.Queries) echo.MiddlewareFunc {
	return requireAuthInternal(sessions, q, false)
}

// RequireAuthCached behaves like RequireAuth but caches active auth_user
// lookups briefly in-process. Call InvalidateUser on user mutations.
func RequireAuthCached(sessions *scs.SessionManager, q *gen.Queries) echo.MiddlewareFunc {
	return requireAuthInternal(sessions, q, true)
}

func requireAuthInternal(sessions *scs.SessionManager, q *gen.Queries, useCache bool) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			var startGen uint64
			if useCache {
				userID := sessions.GetInt64(c.Request().Context(), SessionKeyUserID)
				if userID <= 0 {
					return handleUnauth(c)
				}
				if principal, ok := defaultAuthUserCache.get(userID); ok {
					c.Set(ContextKeyPrincipal, principal)
					return next(c)
				}
				startGen = defaultAuthUserCache.currentGen()
			}
			principal, ok, err := LoadPrincipal(c, sessions, q)
			if err != nil {
				return err
			}
			if !ok {
				return handleUnauth(c)
			}
			if useCache {
				defaultAuthUserCache.set(principal.UserID, principal, startGen)
			}
			c.Set(ContextKeyPrincipal, principal)
			return next(c)
		}
	}
}

func RequireRole(role string) echo.MiddlewareFunc {
	role = strings.ToLower(strings.TrimSpace(role))
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			p, ok := PrincipalFromContext(c)
			if !ok {
				return handleUnauth(c)
			}
			if strings.ToLower(strings.TrimSpace(p.Role)) != role {
				c.Set(ContextKeyRequiredRole, role)
				return echo.NewHTTPError(http.StatusForbidden, http.StatusText(http.StatusForbidden))
			}
			return next(c)
		}
	}
}

func handleUnauth(c *echo.Context) error {
	location := "/login"
	if c.Request().Method == http.MethodGet {
		if next := SanitizeNext(c.Request().URL.RequestURI()); next != "" {
			location = "/login?next=" + url.QueryEscape(next)
		}
	}
	if isHXRequest(c) {
		addVary(c, "HX-Request")
		c.Response().Header().Set("HX-Redirect", location)
		return c.NoContent(http.StatusOK)
	}
	return c.Redirect(http.StatusSeeOther, location)
}

func isHXRequest(c *echo.Context) bool {
	if c == nil || c.Request() == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(c.Request().Header.Get("HX-Request")), "true")
}

func addVary(c *echo.Context, value string) {
	if c == nil {
		return
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return
	}

	header := c.Response().Header()
	for _, line := range header.Values(echo.HeaderVary) {
		for existing := range strings.SplitSeq(line, ",") {
			if strings.EqualFold(strings.TrimSpace(existing), value) {
				return
			}
		}
	}
	header.Add(echo.HeaderVary, value)
}

func SanitizeNext(next string) string {
	next = strings.TrimSpace(next)
	if next == "" || len(next) > 2048 {
		return ""
	}
	if strings.ContainsAny(next, "\r\n") {
		return ""
	}

	if next[0] != '/' {
		return ""
	}
	if len(next) < 2 {
		return ""
	}
	if next[1] == '/' || next[1] == '\\' {
		return ""
	}
	if next[1] == '%' && len(next) >= 4 {
		hi, okHi := fromHex(next[2])
		lo, okLo := fromHex(next[3])
		if okHi && okLo {
			decoded := (hi << 4) | lo
			if decoded == '/' || decoded == '\\' {
				return ""
			}
		}
	}

	u, err := url.Parse(next)
	if err != nil || u.IsAbs() || u.Host != "" || u.Scheme != "" {
		return ""
	}
	if u.Path == "/login" || strings.HasPrefix(u.Path, "/login/") {
		return ""
	}
	if strings.Contains(next, "\\") {
		return ""
	}
	return next
}

func fromHex(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}
