package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iabasraza/lucid/internal/broker"
	"github.com/iabasraza/lucid/internal/grpcserver"
	"github.com/iabasraza/lucid/internal/worker"
)

func signGitHub(payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func TestDistributedEndToEndRunAndSSELogs(t *testing.T) {
	b := broker.New(broker.Options{LeaseTTL: 5 * time.Second, MaxAttempts: 2})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := httptest.NewServer(NewHandler(Options{Broker: b, Logger: logger}))
	defer srv.Close()

	// Start gRPC WorkerService alongside the Gin HTTP API.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := grpcserver.NewGRPCServer(grpcserver.Options{Broker: b, Logger: logger})
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	// Start a real worker agent connected over bidirectional gRPC streaming.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := worker.New(worker.Options{
		GRPCAddr:          lis.Addr().String(),
		WorkerID:          "test-agent-1",
		HeartbeatInterval: 100 * time.Millisecond,
		Logger:            logger,
	})
	agentDone := make(chan struct{})
	go func() {
		defer close(agentDone)
		_ = agent.Run(ctx)
	}()

	pipelineYAML := `
name: distributed-demo
steps:
  - id: step1
    run: echo hello-from-worker
  - id: step2
    needs: [step1]
    run: echo second-step-done
`
	resp, err := http.Post(srv.URL+"/runs", "application/yaml", strings.NewReader(pipelineYAML))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /runs got %d, want 201", resp.StatusCode)
	}
	var submitted broker.Run
	if err := json.NewDecoder(resp.Body).Decode(&submitted); err != nil {
		t.Fatal(err)
	}

	// Open live SSE log stream until both step outputs arrive.
	sseCtx, cancelSSE := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelSSE()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, srv.URL+"/runs/"+submitted.ID+"/logs", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	defer sseResp.Body.Close()

	var sawFirst, sawSecond bool
	sc := bufio.NewScanner(sseResp.Body)
	for sc.Scan() {
		line := sc.Text()
		if strings.Contains(line, "hello-from-worker") {
			sawFirst = true
		}
		if strings.Contains(line, "second-step-done") {
			sawSecond = true
		}
		if sawFirst && sawSecond {
			break
		}
	}
	if !sawFirst || !sawSecond {
		t.Fatalf("SSE stream missed expected logs: sawFirst=%v sawSecond=%v", sawFirst, sawSecond)
	}

	// Wait briefly for broker status to flip to succeeded.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got, _ := b.GetRun(submitted.ID)
		if got.Status == broker.RunSucceeded {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	finalRun, _ := b.GetRun(submitted.ID)
	if finalRun.Status != broker.RunSucceeded {
		t.Fatalf("expected RunSucceeded, got %s", finalRun.Status)
	}

	// Verify /healthz and /metrics respond cleanly.
	for _, path := range []string{"/healthz", "/metrics"} {
		r, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("%s returned %d", path, r.StatusCode)
		}
		if path == "/metrics" && !strings.Contains(string(body), "lucid_jobs_succeeded_total 2") {
			t.Fatalf("unexpected metrics body:\n%s", body)
		}
	}

	cancel()
	select {
	case <-agentDone:
	case <-time.After(2 * time.Second):
		t.Fatal("worker agent did not shut down cleanly")
	}
}

func TestGitHubWebhookHMACVerification(t *testing.T) {
	dir := t.TempDir()
	pipePath := filepath.Join(dir, "lucid.yaml")
	if err := os.WriteFile(pipePath, []byte("name: hook\nsteps:\n  - id: ok\n    run: echo ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	b := broker.New(broker.Options{})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	const secret = "top-secret-hmac"
	srv := httptest.NewServer(NewHandler(Options{
		Broker:          b,
		Logger:          logger,
		WebhookSecret:   secret,
		DefaultPipeline: pipePath,
	}))
	defer srv.Close()

	payload := []byte(`{"ref":"refs/heads/main"}`)

	// Bad signature rejected with 401.
	badReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/webhooks/github", bytes.NewReader(payload))
	badReq.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad signature got %d, want 401", badResp.StatusCode)
	}

	// Valid signature triggers a run and returns 202.
	goodReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/webhooks/github", bytes.NewReader(payload))
	goodReq.Header.Set("X-Hub-Signature-256", signGitHub(payload, secret))
	goodResp, err := http.DefaultClient.Do(goodReq)
	if err != nil {
		t.Fatal(err)
	}
	defer goodResp.Body.Close()
	if goodResp.StatusCode != http.StatusAccepted {
		t.Fatalf("valid signature got %d, want 202", goodResp.StatusCode)
	}
}
