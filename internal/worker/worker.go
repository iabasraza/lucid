// Package worker implements a polling agent that claims leased jobs from a
// lucid coordinator server, sends heartbeats, executes steps, and streams logs.
package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/iabasraza/lucid/internal/broker"
)

// Options configures a worker Agent.
type Options struct {
	ServerURL         string
	WorkerID          string
	WorkDir           string
	PollInterval      time.Duration
	HeartbeatInterval time.Duration
	Logger            *slog.Logger
	HTTPClient        *http.Client
}

// Agent connects to a coordinator HTTP API and executes leased step jobs.
type Agent struct {
	serverURL         string
	workerID          string
	workDir           string
	pollInterval      time.Duration
	heartbeatInterval time.Duration
	logger            *slog.Logger
	client            *http.Client
}

// New creates a worker Agent with sensible defaults.
func New(opts Options) *Agent {
	if opts.PollInterval <= 0 {
		opts.PollInterval = 250 * time.Millisecond
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = 3 * time.Second
	}
	if opts.WorkerID == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "worker"
		}
		opts.WorkerID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: 10 * time.Second}
	}
	return &Agent{
		serverURL:         strings.TrimRight(opts.ServerURL, "/"),
		workerID:          opts.WorkerID,
		workDir:           opts.WorkDir,
		pollInterval:      opts.PollInterval,
		heartbeatInterval: opts.HeartbeatInterval,
		logger:            opts.Logger,
		client:            opts.HTTPClient,
	}
}

// Run polls for jobs and executes them until ctx is cancelled.
func (a *Agent) Run(ctx context.Context) error {
	a.logger.Info("lucid worker started", "worker_id", a.workerID, "server", a.serverURL)
	ticker := time.NewTicker(a.pollInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			a.logger.Info("lucid worker stopped", "worker_id", a.workerID)
			return nil
		}

		job, ok, err := a.claim(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			a.logger.Debug("claim failed", "err", err)
		} else if ok {
			a.execute(ctx, job)
			continue // immediately poll again while work is available
		}

		select {
		case <-ctx.Done():
			a.logger.Info("lucid worker stopped", "worker_id", a.workerID)
			return nil
		case <-ticker.C:
		}
	}
}

func (a *Agent) claim(ctx context.Context) (*broker.Job, bool, error) {
	body, err := json.Marshal(broker.ClaimRequest{WorkerID: a.workerID})
	if err != nil {
		return nil, false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.serverURL+"/agent/claim", bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNoContent {
		return nil, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("claim returned status %d", resp.StatusCode)
	}
	var job broker.Job
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		return nil, false, err
	}
	return &job, true, nil
}

func (a *Agent) execute(parent context.Context, job *broker.Job) {
	a.logger.Info("executing leased job", "job_id", job.ID, "run_id", job.RunID, "step", job.StepID, "attempt", job.Attempt)

	jobCtx, cancelJob := context.WithCancel(parent)
	defer cancelJob()

	if job.Timeout > 0 {
		var cancelTimeout context.CancelFunc
		jobCtx, cancelTimeout = context.WithTimeout(jobCtx, job.Timeout)
		defer cancelTimeout()
	}

	// Start background heartbeat loop to renew lease and observe server cancellations.
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(a.heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-jobCtx.Done():
				return
			case <-ticker.C:
				hb, err := a.heartbeat(jobCtx, job)
				if err != nil {
					a.logger.Debug("heartbeat failed", "job_id", job.ID, "err", err)
					continue
				}
				if hb.Cancelled {
					a.logger.Info("job cancelled by coordinator", "job_id", job.ID)
					cancelJob()
					return
				}
			}
		}
	}()

	cmd := exec.CommandContext(jobCtx, "sh", "-c", job.Command)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = 2 * time.Second

	if dir := resolveDir(a.workDir, job.Dir); dir != "" {
		cmd.Dir = dir
	}
	env := os.Environ()
	for k, v := range job.Env {
		env = append(env, k+"="+v)
	}
	cmd.Env = env

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		cancelJob()
		<-hbDone
		_ = a.complete(parent, job, broker.CompleteRequest{
			LeaseID: job.LeaseID, Status: broker.JobFailed, ExitCode: -1, Error: err.Error(),
		})
		return
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		cancelJob()
		<-hbDone
		_ = a.complete(parent, job, broker.CompleteRequest{
			LeaseID: job.LeaseID, Status: broker.JobFailed, ExitCode: -1, Error: err.Error(),
		})
		return
	}

	if err := cmd.Start(); err != nil {
		cancelJob()
		<-hbDone
		_ = a.complete(parent, job, broker.CompleteRequest{
			LeaseID: job.LeaseID, Status: broker.JobFailed, ExitCode: -1, Error: err.Error(),
		})
		return
	}

	streamDone := make(chan struct{}, 2)
	stream := func(name string, r io.Reader) {
		defer func() { streamDone <- struct{}{} }()
		sc := bufio.NewScanner(r)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			_ = a.appendLog(parent, job, name, sc.Text())
		}
	}
	go stream("stdout", stdoutPipe)
	go stream("stderr", stderrPipe)

	<-streamDone
	<-streamDone
	runErr := cmd.Wait()

	cancelJob()
	<-hbDone

	req := broker.CompleteRequest{LeaseID: job.LeaseID}
	switch {
	case runErr == nil:
		req.Status = broker.JobSucceeded
	case job.Timeout > 0 && errors.Is(jobCtx.Err(), context.DeadlineExceeded):
		req.Status = broker.JobTimedOut
		req.ExitCode = exitCode(runErr)
		req.Error = fmt.Sprintf("timed out after %s", job.Timeout)
	case errors.Is(jobCtx.Err(), context.Canceled):
		req.Status = broker.JobCancelled
		req.ExitCode = exitCode(runErr)
		req.Error = "cancelled"
	default:
		req.Status = broker.JobFailed
		req.ExitCode = exitCode(runErr)
		req.Error = runErr.Error()
	}

	if err := a.complete(parent, job, req); err != nil {
		a.logger.Warn("complete job failed", "job_id", job.ID, "err", err)
	}
}

func (a *Agent) heartbeat(ctx context.Context, job *broker.Job) (broker.HeartbeatResponse, error) {
	body, _ := json.Marshal(broker.HeartbeatRequest{WorkerID: a.workerID, LeaseID: job.LeaseID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.serverURL+"/agent/jobs/"+job.ID+"/heartbeat", bytes.NewReader(body))
	if err != nil {
		return broker.HeartbeatResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return broker.HeartbeatResponse{}, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return broker.HeartbeatResponse{}, fmt.Errorf("heartbeat returned %d", resp.StatusCode)
	}
	var out broker.HeartbeatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return broker.HeartbeatResponse{}, err
	}
	return out, nil
}

func (a *Agent) appendLog(ctx context.Context, job *broker.Job, stream, line string) error {
	body, _ := json.Marshal(broker.AppendLogRequest{LeaseID: job.LeaseID, Stream: stream, Line: line})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.serverURL+"/agent/jobs/"+job.ID+"/logs", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return nil
}

func (a *Agent) complete(ctx context.Context, job *broker.Job, payload broker.CompleteRequest) error {
	// Use a short fresh context if parent is already shutting down so the result still lands.
	cctx := ctx
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		cctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(cctx, http.MethodPost, a.serverURL+"/agent/jobs/"+job.ID+"/complete", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("complete returned %d", resp.StatusCode)
	}
	return nil
}

func resolveDir(base, sub string) string {
	if sub == "" {
		return base
	}
	if filepath.IsAbs(sub) || base == "" {
		return sub
	}
	return filepath.Join(base, sub)
}

func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}
