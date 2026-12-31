// Package api exposes the lucid coordinator REST API, HMAC-SHA256 webhook
// receiver, worker agent protocol, live SSE log streaming, and metrics using Gin.
package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/iabasraza/lucid/internal/broker"
	"github.com/iabasraza/lucid/internal/dag"
	"github.com/iabasraza/lucid/internal/observability"
)

const (
	maxPipelineBytes = 1 << 20 // 1 MiB
	maxJSONBytes     = 1 << 20 // 1 MiB
)

// Options configures the Gin coordinator HTTP handler.
type Options struct {
	Broker          *broker.Broker
	Logger          *slog.Logger
	WebhookSecret   string
	DefaultPipeline string // path to pipeline YAML triggered by webhooks
	Metrics         *observability.Metrics
}

// NewHandler builds a Gin engine serving all control, webhook, agent, and
// observability endpoints.
func NewHandler(opts Options) http.Handler {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	metrics := opts.Metrics
	if metrics == nil {
		metrics = observability.NewMetrics(opts.Broker)
	}
	s := &server{
		broker:          opts.Broker,
		logger:          logger,
		webhookSecret:   opts.WebhookSecret,
		defaultPipeline: opts.DefaultPipeline,
		metrics:         metrics,
	}

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery(), s.otelAndMetricsMiddleware())

	// Observability
	r.GET("/healthz", s.handleHealthz)
	r.GET("/metrics", gin.WrapH(metrics.Handler()))

	// Control API group
	runs := r.Group("/runs")
	{
		runs.POST("", s.handleSubmitRun)
		runs.GET("", s.handleListRuns)
		runs.GET("/:id", s.handleGetRun)
		runs.POST("/:id/cancel", s.handleCancelRun)
		runs.GET("/:id/logs", s.handleStreamLogs)
	}

	// GitHub webhook trigger group
	webhooks := r.Group("/webhooks")
	{
		webhooks.POST("/github", s.handleGitHubWebhook)
	}

	// Worker agent protocol group
	agent := r.Group("/agent")
	{
		agent.POST("/claim", s.handleAgentClaim)
		agent.POST("/jobs/:id/heartbeat", s.handleAgentHeartbeat)
		agent.POST("/jobs/:id/logs", s.handleAgentLog)
		agent.POST("/jobs/:id/complete", s.handleAgentComplete)
	}

	return r
}

type server struct {
	broker          *broker.Broker
	logger          *slog.Logger
	webhookSecret   string
	defaultPipeline string
	metrics         *observability.Metrics
}

func (s *server) otelAndMetricsMiddleware() gin.HandlerFunc {
	tracer := observability.Tracer()
	return func(c *gin.Context) {
		start := time.Now()

		// Extract incoming W3C traceparent if present.
		ctx := otel.GetTextMapPropagator().Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))
		route := c.FullPath()
		if route == "" {
			route = c.Request.URL.Path
		}
		ctx, span := tracer.Start(ctx, c.Request.Method+" "+route,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.method", c.Request.Method),
				attribute.String("http.route", route),
			),
		)
		defer span.End()

		c.Request = c.Request.WithContext(ctx)
		c.Next()

		status := c.Writer.Status()
		dur := time.Since(start)
		span.SetAttributes(attribute.Int("http.status_code", status))

		s.metrics.HTTPDuration.WithLabelValues(
			c.Request.Method,
			route,
			strconv.Itoa(status),
		).Observe(dur.Seconds())

		s.logger.Debug("http request",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", status,
			"duration_ms", dur.Milliseconds(),
		)
	}
}

func (s *server) handleHealthz(c *gin.Context) {
	c.String(http.StatusOK, "ok\n")
}

func (s *server) handleSubmitRun(c *gin.Context) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, maxPipelineBytes))
	if err != nil {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "pipeline body exceeds 1 MiB limit"})
		return
	}
	g, err := dag.Parse(body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	run, err := s.broker.Submit(g)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, run)
}

func (s *server) handleListRuns(c *gin.Context) {
	c.JSON(http.StatusOK, s.broker.ListRuns())
}

func (s *server) handleGetRun(c *gin.Context) {
	run, err := s.broker.GetRun(c.Param("id"))
	if errors.Is(err, broker.ErrRunNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, run)
}

func (s *server) handleCancelRun(c *gin.Context) {
	id := c.Param("id")
	if err := s.broker.CancelRun(id); err != nil {
		if errors.Is(err, broker.ErrRunNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	run, _ := s.broker.GetRun(id)
	c.JSON(http.StatusOK, run)
}

func (s *server) handleStreamLogs(c *gin.Context) {
	rc := http.NewResponseController(c.Writer)
	_ = rc.SetWriteDeadline(time.Time{})

	history, ch, unsub, err := s.broker.Subscribe(c.Param("id"))
	if errors.Is(err, broker.ErrRunNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	defer unsub()

	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Status(http.StatusOK)

	send := func(ev broker.LogEvent) error {
		data, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(c.Writer, "id: %d\nevent: log\ndata: %s\n\n", ev.Seq, data); err != nil {
			return err
		}
		c.Writer.Flush()
		return nil
	}

	for _, ev := range history {
		if err := send(ev); err != nil {
			return
		}
	}

	ctx := c.Request.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if err := send(ev); err != nil {
				return
			}
		}
	}
}

func (s *server) handleGitHubWebhook(c *gin.Context) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, maxPipelineBytes))
	if err != nil {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "webhook payload too large"})
		return
	}

	if s.webhookSecret != "" {
		sig := c.GetHeader("X-Hub-Signature-256")
		if !VerifyHMACSHA256(body, s.webhookSecret, sig) {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid webhook signature"})
			return
		}
	}

	if s.defaultPipeline == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "no default pipeline configured for webhooks"})
		return
	}
	g, err := dag.LoadFile(s.defaultPipeline)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	run, err := s.broker.Submit(g)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusAccepted, run)
}

func (s *server) handleAgentClaim(c *gin.Context) {
	var req broker.ClaimRequest
	if !bindLimitedJSON(c, &req) {
		return
	}
	job, ok := s.broker.Claim(req.WorkerID)
	if !ok {
		c.Status(http.StatusNoContent)
		return
	}
	c.JSON(http.StatusOK, job)
}

func (s *server) handleAgentHeartbeat(c *gin.Context) {
	var req broker.HeartbeatRequest
	if !bindLimitedJSON(c, &req) {
		return
	}
	resp, err := s.broker.Heartbeat(c.Param("id"), req.LeaseID, req.WorkerID)
	if err != nil {
		writeBrokerError(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (s *server) handleAgentLog(c *gin.Context) {
	var req broker.AppendLogRequest
	if !bindLimitedJSON(c, &req) {
		return
	}
	if err := s.broker.AppendLog(c.Param("id"), req.LeaseID, req.Stream, req.Line); err != nil {
		writeBrokerError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *server) handleAgentComplete(c *gin.Context) {
	var req broker.CompleteRequest
	if !bindLimitedJSON(c, &req) {
		return
	}
	if err := s.broker.Complete(c.Param("id"), req.LeaseID, req); err != nil {
		writeBrokerError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// VerifyHMACSHA256 checks a GitHub-style "sha256=<hex>" signature in constant time.
func VerifyHMACSHA256(payload []byte, secret, signatureHeader string) bool {
	hexSig, ok := strings.CutPrefix(signatureHeader, "sha256=")
	if !ok || hexSig == "" {
		return false
	}
	got, err := hex.DecodeString(hexSig)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	expected := mac.Sum(nil)
	return hmac.Equal(got, expected)
}

func bindLimitedJSON(c *gin.Context, dst any) bool {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxJSONBytes)
	if err := c.ShouldBindJSON(dst); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid json: " + err.Error()})
		return false
	}
	return true
}

func writeBrokerError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, broker.ErrJobNotFound), errors.Is(err, broker.ErrRunNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case errors.Is(err, broker.ErrLeaseMismatch):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	}
}
