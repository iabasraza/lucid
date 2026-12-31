// Package web serves the embedded lucid live DAG dashboard using Echo v4
// and proxies /api/* (including SSE log streams) to the Gin coordinator API.
package web

import (
	"embed"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

//go:embed static/index.html
var staticFS embed.FS

// Options configures the Echo web dashboard server.
type Options struct {
	APIURL string // base URL of the Gin coordinator (e.g. http://127.0.0.1:8090)
	Logger *slog.Logger
}

// NewHandler creates an Echo v4 http.Handler serving the live DAG dashboard
// and proxying /api/* requests (including SSE streams) to the coordinator API.
func NewHandler(opts Options) (http.Handler, error) {
	if strings.TrimSpace(opts.APIURL) == "" {
		return nil, fmt.Errorf("api URL cannot be empty")
	}
	target, err := url.Parse(opts.APIURL)
	if err != nil || target.Scheme == "" || target.Host == "" {
		return nil, fmt.Errorf("invalid api URL %q", opts.APIURL)
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	// Flush immediately so SSE /api/runs/:id/logs streams in real time.
	proxy.FlushInterval = -1
	origDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		origDirector(req)
		req.URL.Path = strings.TrimPrefix(req.URL.Path, "/api")
		if req.URL.Path == "" {
			req.URL.Path = "/"
		}
		req.Host = target.Host
	}

	e := echo.New()
	e.HideBanner = true
	e.HidePort = true
	e.Use(middleware.Recover())
	e.Use(middleware.CORS())
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			start := time.Now()
			err := next(c)
			logger.Debug("web request",
				"method", c.Request().Method,
				"path", c.Request().URL.Path,
				"status", c.Response().Status,
				"duration_ms", time.Since(start).Milliseconds(),
			)
			return err
		}
	})

	indexHTML, err := staticFS.ReadFile("static/index.html")
	if err != nil {
		return nil, fmt.Errorf("load embedded index.html: %w", err)
	}

	e.GET("/", func(c echo.Context) error {
		return c.HTMLBlob(http.StatusOK, indexHTML)
	})

	e.GET("/healthz", func(c echo.Context) error {
		return c.String(http.StatusOK, "ok\n")
	})

	e.Any("/api/*", func(c echo.Context) error {
		rc := http.NewResponseController(c.Response().Writer)
		_ = rc.SetWriteDeadline(time.Time{})
		proxy.ServeHTTP(c.Response().Writer, c.Request())
		return nil
	})

	return e, nil
}
