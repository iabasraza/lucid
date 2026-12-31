package web

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/iabasraza/lucid/internal/api"
	"github.com/iabasraza/lucid/internal/broker"
)

func TestEchoDashboardAndProxyToGinCoordinator(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	b := broker.New(broker.Options{})

	ginCoord := httptest.NewServer(api.NewHandler(api.Options{Broker: b, Logger: logger}))
	defer ginCoord.Close()

	echoHandler, err := NewHandler(Options{APIURL: ginCoord.URL, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	echoSrv := httptest.NewServer(echoHandler)
	defer echoSrv.Close()

	// Embedded dashboard HTML served by Echo.
	resp, err := http.Get(echoSrv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "Echo UI + Gin API") {
		t.Fatalf("unexpected dashboard response: status=%d", resp.StatusCode)
	}

	// Submitting a pipeline through Echo /api/runs proxies cleanly to Gin /runs.
	pipe := "name: via-echo\nsteps:\n  - id: hello\n    run: echo hi\n"
	postResp, err := http.Post(echoSrv.URL+"/api/runs", "application/yaml", strings.NewReader(pipe))
	if err != nil {
		t.Fatal(err)
	}
	_ = postResp.Body.Close()
	if postResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/runs got %d, want 201", postResp.StatusCode)
	}

	listResp, err := http.Get(echoSrv.URL + "/api/runs")
	if err != nil {
		t.Fatal(err)
	}
	listBody, _ := io.ReadAll(listResp.Body)
	_ = listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK || !strings.Contains(string(listBody), "via-echo") {
		t.Fatalf("GET /api/runs got %d body=%s", listResp.StatusCode, listBody)
	}
}
