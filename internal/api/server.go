// Package api exposes the lucid coordinator REST API, HMAC-SHA256 webhook
// receiver, worker agent protocol, live SSE log streaming, and metrics.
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
	"strings"
	"time"

	"github.com/iabasraza/lucid/internal/broker"
	"github.com/iabasraza/lucid/internal/dag"
)

const (
	maxPipelineBytes = 1 << 20 // 1 MiB
	maxJSONBytes     = 1 << 20 // 1 MiB
)

// Options configures the coordinator HTTP handler.
type Options struct {
	Broker          *broker.Broker
	Logger          *slog.Logger
	WebhookSecret   string
	DefaultPipeline string // path to pipeline YAML triggered by webhooks
}

// NewHandler returns an http.Handler serving all control, webhook, agent, and
// observability endpoints.
func NewHandler(opts Options) http.Handler {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	s := &server{
		broker:          opts.Broker,
		logger:          logger,
		webhookSecret:   opts.WebhookSecret,
		defaultPipeline: opts.DefaultPipeline,
	}

	mux := http.NewServeMux()

	// Observability
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /metrics", s.handleMetrics)

	// Control API
	mux.HandleFunc("POST /runs", s.handleSubmitRun)
	mux.HandleFunc("GET /runs", s.handleListRuns)
	mux.HandleFunc("GET /runs/{id}", s.handleGetRun)
	mux.HandleFunc("POST /runs/{id}/cancel", s.handleCancelRun)
	mux.HandleFunc("GET /runs/{id}/logs", s.handleStreamLogs)

	// GitHub webhook trigger
	mux.HandleFunc("POST /webhooks/github", s.handleGitHubWebhook)

	// Worker agent protocol
	mux.HandleFunc("POST /agent/claim", s.handleAgentClaim)
	mux.HandleFunc("POST /agent/jobs/{id}/heartbeat", s.handleAgentHeartbeat)
	mux.HandleFunc("POST /agent/jobs/{id}/logs", s.handleAgentLog)
	mux.HandleFunc("POST /agent/jobs/{id}/complete", s.handleAgentComplete)

	return s.recoverMiddleware(s.logMiddleware(mux))
}

type server struct {
	broker          *broker.Broker
	logger          *slog.Logger
	webhookSecret   string
	defaultPipeline string
}

func (s *server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ok\n"))
}

func (s *server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	st := s.broker.Stats()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "lucid_runs_total %d\n", st.RunsTotal)
	fmt.Fprintf(w, "lucid_runs_active %d\n", st.RunsActive)
	fmt.Fprintf(w, "lucid_jobs_queued %d\n", st.JobsQueued)
	fmt.Fprintf(w, "lucid_jobs_leased %d\n", st.JobsLeased)
	fmt.Fprintf(w, "lucid_jobs_succeeded_total %d\n", st.JobsSucceeded)
	fmt.Fprintf(w, "lucid_jobs_failed_total %d\n", st.JobsFailed)
	fmt.Fprintf(w, "lucid_leases_requeued_total %d\n", st.LeasesRequeued)
	fmt.Fprintf(w, "lucid_workers_seen %d\n", st.WorkersSeen)
	fmt.Fprintf(w, "lucid_log_events_total %d\n", st.LogEventsTotal)
}

func (s *server) handleSubmitRun(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPipelineBytes))
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, "pipeline body exceeds 1 MiB limit")
		return
	}
	g, err := dag.Parse(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	run, err := s.broker.Submit(g)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, run)
}

func (s *server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.broker.ListRuns())
}

func (s *server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	run, err := s.broker.GetRun(r.PathValue("id"))
	if errors.Is(err, broker.ErrRunNotFound) {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, run)
}

func (s *server) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.broker.CancelRun(id); err != nil {
		if errors.Is(err, broker.ErrRunNotFound) {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	run, _ := s.broker.GetRun(id)
	writeJSON(w, http.StatusOK, run)
}

func (s *server) handleStreamLogs(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	history, ch, unsub, err := s.broker.Subscribe(r.PathValue("id"))
	if errors.Is(err, broker.ErrRunNotFound) {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer unsub()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	send := func(ev broker.LogEvent) error {
		data, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "id: %d\nevent: log\ndata: %s\n\n", ev.Seq, data); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	for _, ev := range history {
		if err := send(ev); err != nil {
			return
		}
	}

	for {
		select {
		case <-r.Context().Done():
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

func (s *server) handleGitHubWebhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPipelineBytes))
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, "webhook payload too large")
		return
	}

	if s.webhookSecret != "" {
		sig := r.Header.Get("X-Hub-Signature-256")
		if !VerifyHMACSHA256(body, s.webhookSecret, sig) {
			writeError(w, http.StatusUnauthorized, "invalid webhook signature")
			return
		}
	}

	if s.defaultPipeline == "" {
		writeError(w, http.StatusServiceUnavailable, "no default pipeline configured for webhooks")
		return
	}
	g, err := dag.LoadFile(s.defaultPipeline)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	run, err := s.broker.Submit(g)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, run)
}

func (s *server) handleAgentClaim(w http.ResponseWriter, r *http.Request) {
	var req broker.ClaimRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	job, ok := s.broker.Claim(req.WorkerID)
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *server) handleAgentHeartbeat(w http.ResponseWriter, r *http.Request) {
	var req broker.HeartbeatRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp, err := s.broker.Heartbeat(r.PathValue("id"), req.LeaseID, req.WorkerID)
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *server) handleAgentLog(w http.ResponseWriter, r *http.Request) {
	var req broker.AppendLogRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.broker.AppendLog(r.PathValue("id"), req.LeaseID, req.Stream, req.Line); err != nil {
		writeBrokerError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) handleAgentComplete(w http.ResponseWriter, r *http.Request) {
	var req broker.CompleteRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.broker.Complete(r.PathValue("id"), req.LeaseID, req); err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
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

func (s *server) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("api panic recovered", "path", r.URL.Path, "panic", rec)
				writeError(w, http.StatusInternalServerError, "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *server) logMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		s.logger.Debug("http request",
			"method", r.Method,
			"path", r.URL.Path,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxJSONBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid json: %w", err)
	}
	return nil
}

func writeBrokerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, broker.ErrJobNotFound), errors.Is(err, broker.ErrRunNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, broker.ErrLeaseMismatch):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeError(w, http.StatusBadRequest, err.Error())
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
