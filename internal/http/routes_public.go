package httpapp

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/labstack/echo/v5/middleware"
	"github.com/open-sspm/open-sspm/internal/http/views"
)

func (es *EchoServer) registerPlatformRoutes() {
	es.e.GET("/healthz", es.h.HandleHealthz)
	es.e.GET("/favicon.ico", func(c *echo.Context) error {
		c.Response().Header().Set(echo.HeaderContentType, echo.MIMETextHTMLCharsetUTF8)
		return c.Redirect(http.StatusMovedPermanently, "/static/favicon.ico")
	})

	staticDir, ok := resolveStaticDir(es.h.Cfg.StaticDir)
	assetVersion := ""
	if ok {
		slog.Info("serving static assets", "dir", staticDir)
		if hash := computeStaticAssetVersion(staticDir); hash != "" {
			assetVersion = hash
			views.SetStaticAssetVersion(hash)
		}
	} else {
		wd, _ := os.Getwd()
		slog.Warn("static assets directory not found; /static may return 404s", "dir", staticDir, "cwd", wd)
	}
	es.e.Static("/static", staticDir, revalidateStaticAssetsForVersion(assetVersion))
}

func computeStaticAssetVersion(staticDir string) string {
	var files []string
	_ = filepath.WalkDir(staticDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		switch strings.ToLower(filepath.Ext(d.Name())) {
		case ".css", ".js", ".mjs":
			rel, relErr := filepath.Rel(staticDir, path)
			if relErr == nil {
				files = append(files, filepath.ToSlash(rel))
			}
		}
		return nil
	})
	if len(files) == 0 {
		return ""
	}
	sort.Strings(files)
	h := sha256.New()
	for _, rel := range files {
		data, err := os.ReadFile(filepath.Join(staticDir, filepath.FromSlash(rel)))
		if err != nil {
			continue
		}
		_, _ = h.Write([]byte(rel))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(data)
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func revalidateStaticAssets(next echo.HandlerFunc) echo.HandlerFunc {
	return revalidateStaticAssetsForVersion("")(next)
}

// revalidateStaticAssetsForVersion marks responses immutable only when the
// requested ?v= query parameter matches the content fingerprint served by this
// process. Unversioned assets (including /static/vendor/*) and mismatched
// rolling-deploy versions always receive Cache-Control: no-cache.
func revalidateStaticAssetsForVersion(expectedVersion string) echo.MiddlewareFunc {
	expectedVersion = strings.TrimSpace(expectedVersion)
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			reqVersion := ""
			if req := c.Request(); req != nil && req.URL != nil {
				reqVersion = req.URL.Query().Get("v")
			}
			if expectedVersion != "" && reqVersion == expectedVersion {
				c.Response().Header().Set("Cache-Control", "public, max-age=31536000, immutable")
			} else {
				c.Response().Header().Set("Cache-Control", "no-cache")
			}
			return next(c)
		}
	}
}

func (es *EchoServer) registerPublicRoutes() {
	public := es.e.Group("")
	public.Use(es.browserMiddleware()...)

	public.GET("/login", es.h.HandleLoginGet)
	public.POST("/login", es.h.HandleLoginPost, loginRateLimiter())
}

func loginRateLimiter() echo.MiddlewareFunc {
	return middleware.RateLimiterWithConfig(middleware.RateLimiterConfig{
		Store: middleware.NewRateLimiterMemoryStoreWithConfig(middleware.RateLimiterMemoryStoreConfig{
			Rate:      0.5,
			Burst:     10,
			ExpiresIn: 10 * time.Minute,
		}),
		IdentifierExtractor: func(c *echo.Context) (string, error) {
			return c.RealIP(), nil
		},
		DenyHandler: func(c *echo.Context, identifier string, err error) error {
			return c.String(http.StatusTooManyRequests, "too many login attempts")
		},
	})
}
