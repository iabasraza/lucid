// Package worker implements a gRPC streaming agent that receives instant job
// assignments from a lucid coordinator, runs commands locally or inside Docker
// containers, transfers remote artifacts, sends heartbeats, streams batched
// log chunks, and reacts immediately to server cancel signals.
package worker

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/iabasraza/lucid/internal/artifacts"
	"github.com/iabasraza/lucid/internal/broker"
	"github.com/iabasraza/lucid/internal/container"
	lucidv1 "github.com/iabasraza/lucid/internal/proto/lucidv1"
)

const (
	logBatchSize      = 32
	logFlushInterval  = 40 * time.Millisecond
	artifactChunkSize = 64 * 1024
)

// Options configures a gRPC streaming worker Agent.
type Options struct {
	GRPCAddr          string
	WorkerID          string
	WorkDir           string
	HeartbeatInterval time.Duration
	ReconnectMin      time.Duration
	ReconnectMax      time.Duration
	Logger            *slog.Logger
	DialOptions       []grpc.DialOption
}

// Agent connects to a lucid coordinator over bidirectional gRPC streaming and
// executes leased step jobs.
type Agent struct {
	grpcAddr          string
	workerID          string
	workDir           string
	heartbeatInterval time.Duration
	reconnectMin      time.Duration
	reconnectMax      time.Duration
	logger            *slog.Logger
	dialOptions       []grpc.DialOption
}

// New creates a worker Agent with sensible defaults.
func New(opts Options) *Agent {
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = 3 * time.Second
	}
	if opts.ReconnectMin <= 0 {
		opts.ReconnectMin = 100 * time.Millisecond
	}
	if opts.ReconnectMax <= 0 {
		opts.ReconnectMax = 3 * time.Second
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
	dialOpts := opts.DialOptions
	if len(dialOpts) == 0 {
		dialOpts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	return &Agent{
		grpcAddr:          strings.TrimSpace(opts.GRPCAddr),
		workerID:          opts.WorkerID,
		workDir:           opts.WorkDir,
		heartbeatInterval: opts.HeartbeatInterval,
		reconnectMin:      opts.ReconnectMin,
		reconnectMax:      opts.ReconnectMax,
		logger:            opts.Logger,
		dialOptions:       dialOpts,
	}
}

// Run connects to the coordinator gRPC WorkerService and executes assigned jobs
// until ctx is cancelled, automatically reconnecting with backoff on disconnects.
func (a *Agent) Run(ctx context.Context) error {
	if a.grpcAddr == "" {
		return errors.New("coordinator gRPC address cannot be empty")
	}

	conn, err := grpc.NewClient(a.grpcAddr, a.dialOptions...)
	if err != nil {
		return fmt.Errorf("create grpc client: %w", err)
	}
	defer conn.Close()

	client := lucidv1.NewWorkerServiceClient(conn)
	a.logger.Info("lucid gRPC worker started", "worker_id", a.workerID, "grpc_addr", a.grpcAddr)

	backoff := a.reconnectMin
	for {
		if ctx.Err() != nil {
			a.logger.Info("lucid worker stopped", "worker_id", a.workerID)
			return nil
		}

		connected, err := a.runSession(ctx, client)
		if ctx.Err() != nil {
			a.logger.Info("lucid worker stopped", "worker_id", a.workerID)
			return nil
		}
		if connected {
			backoff = a.reconnectMin
		}
		if err != nil {
			a.logger.Debug("grpc stream ended; reconnecting", "worker_id", a.workerID, "backoff", backoff, "err", err)
		}

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			a.logger.Info("lucid worker stopped", "worker_id", a.workerID)
			return nil
		case <-timer.C:
		}
		backoff = min(backoff*2, a.reconnectMax)
	}
}

type activeJob struct {
	jobID          string
	leaseID        string
	cancel         context.CancelFunc
	serverCanceled *atomic.Bool
}

func (a *Agent) runSession(parent context.Context, client lucidv1.WorkerServiceClient) (bool, error) {
	sessionCtx, cancelSession := context.WithCancel(parent)
	defer cancelSession()

	stream, err := client.Connect(sessionCtx)
	if err != nil {
		return false, err
	}

	var sendMu sync.Mutex
	send := func(msg *lucidv1.WorkerMessage) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(msg)
	}

	if err := send(&lucidv1.WorkerMessage{
		Payload: &lucidv1.WorkerMessage_Hello{
			Hello: &lucidv1.WorkerHello{WorkerId: a.workerID},
		},
	}); err != nil {
		return false, err
	}

	if err := send(&lucidv1.WorkerMessage{
		Payload: &lucidv1.WorkerMessage_Ready{
			Ready: &lucidv1.WorkerReady{},
		},
	}); err != nil {
		return false, err
	}

	var (
		activeMu sync.Mutex
		active   *activeJob
		jobWG    sync.WaitGroup
	)
	defer func() {
		cancelSession()
		jobWG.Wait()
	}()

	setActive := func(aj *activeJob) {
		activeMu.Lock()
		active = aj
		activeMu.Unlock()
	}
	clearActive := func(jobID, leaseID string) {
		activeMu.Lock()
		if active != nil && active.jobID == jobID && active.leaseID == leaseID {
			active = nil
		}
		activeMu.Unlock()
	}
	cancelActive := func(jobID, leaseID string) {
		activeMu.Lock()
		aj := active
		activeMu.Unlock()
		if aj == nil {
			return
		}
		if aj.jobID != jobID {
			return
		}
		if leaseID != "" && aj.leaseID != leaseID {
			return
		}
		aj.serverCanceled.Store(true)
		aj.cancel()
	}

	for {
		msg, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return true, nil
			}
			return true, err
		}

		switch p := msg.Payload.(type) {
		case *lucidv1.CoordinatorMessage_Assign:
			job := p.Assign
			jobWG.Add(1)
			go func() {
				defer jobWG.Done()
				a.execute(sessionCtx, client, send, job, setActive, clearActive)
				if sessionCtx.Err() == nil {
					_ = send(&lucidv1.WorkerMessage{
						Payload: &lucidv1.WorkerMessage_Ready{
							Ready: &lucidv1.WorkerReady{},
						},
					})
				}
			}()

		case *lucidv1.CoordinatorMessage_Cancel:
			c := p.Cancel
			a.logger.Info("job cancel pushed by coordinator", "job_id", c.GetJobId(), "reason", c.GetReason())
			cancelActive(c.GetJobId(), c.GetLeaseId())

		case *lucidv1.CoordinatorMessage_HeartbeatAck:
			ack := p.HeartbeatAck
			if ack.GetCancelled() {
				a.logger.Info("job cancelled via heartbeat ack", "job_id", ack.GetJobId())
				cancelActive(ack.GetJobId(), "")
			}
		}
	}
}

func (a *Agent) execute(
	sessionCtx context.Context,
	client lucidv1.WorkerServiceClient,
	send func(*lucidv1.WorkerMessage) error,
	job *lucidv1.JobAssignment,
	setActive func(*activeJob),
	clearActive func(jobID, leaseID string),
) {
	a.logger.Info("executing leased job",
		"job_id", job.GetJobId(),
		"run_id", job.GetRunId(),
		"step", job.GetStepId(),
		"attempt", job.GetAttempt(),
		"image", job.GetImage(),
	)

	jobCtx, cancelJob := context.WithCancel(sessionCtx)
	defer cancelJob()

	if ns := job.GetTimeoutNs(); ns > 0 {
		var cancelTimeout context.CancelFunc
		jobCtx, cancelTimeout = context.WithTimeout(jobCtx, time.Duration(ns))
		defer cancelTimeout()
	}

	var serverCanceled atomic.Bool
	setActive(&activeJob{
		jobID:          job.GetJobId(),
		leaseID:        job.GetLeaseId(),
		cancel:         cancelJob,
		serverCanceled: &serverCanceled,
	})
	defer clearActive(job.GetJobId(), job.GetLeaseId())

	sendLog := func(streamName string, lines ...string) {
		if len(lines) == 0 || sessionCtx.Err() != nil {
			return
		}
		_ = send(&lucidv1.WorkerMessage{
			Payload: &lucidv1.WorkerMessage_LogChunk{
				LogChunk: &lucidv1.LogChunk{
					JobId:   job.GetJobId(),
					LeaseId: job.GetLeaseId(),
					Stream:  streamName,
					Lines:   lines,
				},
			},
		})
	}

	sendComplete := func(st broker.JobStatus, exitCode int, errMsg string) {
		if sessionCtx.Err() != nil {
			// Worker is shutting down or disconnected; leave completion unset so
			// the coordinator's lease reaper re-queues the job for another worker.
			return
		}
		if err := send(&lucidv1.WorkerMessage{
			Payload: &lucidv1.WorkerMessage_Complete{
				Complete: &lucidv1.JobComplete{
					JobId:    job.GetJobId(),
					LeaseId:  job.GetLeaseId(),
					Status:   string(st),
					ExitCode: int32(exitCode),
					Error:    errMsg,
				},
			},
		}); err != nil {
			a.logger.Warn("send JobComplete failed", "job_id", job.GetJobId(), "err", err)
		}
	}

	// Start background heartbeat loop over the persistent gRPC stream.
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
				_ = send(&lucidv1.WorkerMessage{
					Payload: &lucidv1.WorkerMessage_Heartbeat{
						Heartbeat: &lucidv1.Heartbeat{
							JobId:    job.GetJobId(),
							LeaseId:  job.GetLeaseId(),
							WorkerId: a.workerID,
						},
					},
				})
			}
		}
	}()
	stopHeartbeat := func() {
		cancelJob()
		<-hbDone
	}

	workDir := a.workDir
	if workDir == "" {
		if wd, err := os.Getwd(); err == nil {
			workDir = wd
		}
	}

	// Step 1: Download any remote artifacts published by upstream dependencies.
	for _, dep := range job.GetNeeds() {
		n, found, err := a.downloadArtifact(jobCtx, client, job.GetRunId(), dep, workDir)
		if err != nil {
			stopHeartbeat()
			sendLog("stderr", fmt.Sprintf("artifact download from %q failed: %v", dep, err))
			sendComplete(broker.JobFailed, -1, fmt.Sprintf("download artifact %q: %v", dep, err))
			return
		}
		if found && n > 0 {
			sendLog("system", fmt.Sprintf("restored %d artifact file(s) from step %q", n, dep))
		}
	}

	// Step 2: Build host or isolated Docker container command.
	var cmd *exec.Cmd
	var err error
	if img := strings.TrimSpace(job.GetImage()); img != "" {
		sendLog("system", "running step in container image "+img)
		cmd, _, err = container.Command(jobCtx, container.Spec{
			Name:    job.GetJobId() + "-" + job.GetLeaseId(),
			Image:   img,
			Command: job.GetCommand(),
			WorkDir: workDir,
			SubDir:  job.GetDir(),
			Env:     job.GetEnv(),
			CPUs:    job.GetCpus(),
			Memory:  job.GetMemory(),
		})
		if err != nil {
			stopHeartbeat()
			sendComplete(broker.JobFailed, -1, err.Error())
			return
		}
	} else {
		cmd = exec.CommandContext(jobCtx, "sh", "-c", job.GetCommand())
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error {
			if cmd.Process == nil {
				return nil
			}
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		cmd.WaitDelay = 2 * time.Second
		if dir := resolveDir(workDir, job.GetDir()); dir != "" {
			cmd.Dir = dir
		}
		env := os.Environ()
		for k, v := range job.GetEnv() {
			env = append(env, k+"="+v)
		}
		cmd.Env = env
	}

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		stopHeartbeat()
		sendComplete(broker.JobFailed, -1, err.Error())
		return
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		stopHeartbeat()
		sendComplete(broker.JobFailed, -1, err.Error())
		return
	}

	if err := cmd.Start(); err != nil {
		stopHeartbeat()
		sendComplete(broker.JobFailed, -1, err.Error())
		return
	}

	// Step 3: Stream stdout and stderr as batched LogChunk messages.
	var streamWG sync.WaitGroup
	streamWG.Add(2)
	streamPipe := func(name string, r io.Reader) {
		defer streamWG.Done()
		linesCh := make(chan string, 64)
		go func() {
			defer close(linesCh)
			sc := bufio.NewScanner(r)
			sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
			for sc.Scan() {
				linesCh <- sc.Text()
			}
		}()

		batch := make([]string, 0, logBatchSize)
		flush := func() {
			if len(batch) == 0 {
				return
			}
			out := make([]string, len(batch))
			copy(out, batch)
			batch = batch[:0]
			sendLog(name, out...)
		}

		ticker := time.NewTicker(logFlushInterval)
		defer ticker.Stop()
		for {
			select {
			case line, ok := <-linesCh:
				if !ok {
					flush()
					return
				}
				batch = append(batch, line)
				if len(batch) >= logBatchSize {
					flush()
				}
			case <-ticker.C:
				flush()
			}
		}
	}
	go streamPipe("stdout", stdoutPipe)
	go streamPipe("stderr", stderrPipe)

	streamWG.Wait()
	runErr := cmd.Wait()

	// Step 4: Upload declared output artifacts before signalling completion so
	// downstream steps see them immediately upon dispatch.
	var uploadErr error
	if runErr == nil && len(job.GetOutputs()) > 0 {
		count, size, digest, uerr := a.packAndUpload(jobCtx, client, job, workDir)
		if uerr != nil {
			uploadErr = uerr
			sendLog("stderr", fmt.Sprintf("artifact upload failed: %v", uerr))
		} else if count > 0 {
			short := digest
			if len(short) > 12 {
				short = short[:12]
			}
			sendLog("system", fmt.Sprintf("uploaded %d artifact file(s) (%d bytes, sha256 %s)", count, size, short))
		}
	}

	// Capture cancellation/timeout reason before stopHeartbeat cancels jobCtx.
	timedOut := job.GetTimeoutNs() > 0 && errors.Is(jobCtx.Err(), context.DeadlineExceeded)
	canceled := serverCanceled.Load() || errors.Is(jobCtx.Err(), context.Canceled)

	stopHeartbeat()

	switch {
	case runErr == nil && uploadErr == nil:
		sendComplete(broker.JobSucceeded, 0, "")
	case uploadErr != nil:
		sendComplete(broker.JobFailed, -1, fmt.Sprintf("upload artifact: %v", uploadErr))
	case timedOut:
		sendComplete(broker.JobTimedOut, exitCode(runErr), fmt.Sprintf("timed out after %s", time.Duration(job.GetTimeoutNs())))
	case canceled:
		sendComplete(broker.JobCancelled, exitCode(runErr), "cancelled")
	default:
		sendComplete(broker.JobFailed, exitCode(runErr), runErr.Error())
	}
}

func (a *Agent) downloadArtifact(
	ctx context.Context,
	client lucidv1.WorkerServiceClient,
	runID, stepID, workDir string,
) (count int, found bool, err error) {
	stream, err := client.DownloadArtifact(ctx, &lucidv1.DownloadArtifactRequest{
		RunId:  runID,
		StepId: stepID,
	})
	if err != nil {
		if status.Code(err) == codes.NotFound || status.Code(err) == codes.FailedPrecondition {
			return 0, false, nil
		}
		return 0, false, err
	}

	first, err := stream.Recv()
	if err != nil {
		if status.Code(err) == codes.NotFound || status.Code(err) == codes.FailedPrecondition {
			return 0, false, nil
		}
		if errors.Is(err, io.EOF) {
			return 0, false, nil
		}
		return 0, false, err
	}

	pr, pw := io.Pipe()
	type extractResult struct {
		count int
		err   error
	}
	resCh := make(chan extractResult, 1)
	go func() {
		n, eerr := artifacts.Extract(pr, workDir)
		if eerr != nil {
			_ = pr.CloseWithError(eerr)
		} else {
			_ = pr.Close()
		}
		resCh <- extractResult{count: n, err: eerr}
	}()

	writeErr := func(werr error) (int, bool, error) {
		_ = pw.CloseWithError(werr)
		<-resCh
		return 0, true, werr
	}

	if data := first.GetData(); len(data) > 0 {
		if _, err := pw.Write(data); err != nil {
			res := <-resCh
			if res.err != nil {
				return 0, true, res.err
			}
			return 0, true, err
		}
	}
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return writeErr(err)
		}
		if data := chunk.GetData(); len(data) > 0 {
			if _, err := pw.Write(data); err != nil {
				res := <-resCh
				if res.err != nil {
					return 0, true, res.err
				}
				return 0, true, err
			}
		}
	}

	_ = pw.Close()
	res := <-resCh
	if res.err != nil {
		return 0, true, res.err
	}
	return res.count, true, nil
}

func (a *Agent) packAndUpload(
	ctx context.Context,
	client lucidv1.WorkerServiceClient,
	job *lucidv1.JobAssignment,
	workDir string,
) (count int, size int64, digest string, err error) {
	tmpFile, err := os.CreateTemp("", "lucid-artifact-*.tar.gz")
	if err != nil {
		return 0, 0, "", err
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	defer os.Remove(tmpPath)

	digest, size, count, err = artifacts.Pack(workDir, job.GetOutputs(), tmpPath)
	if err != nil {
		return 0, 0, "", err
	}
	if count == 0 {
		return 0, 0, "", nil
	}

	f, err := os.Open(tmpPath)
	if err != nil {
		return 0, 0, "", err
	}
	defer f.Close()

	stream, err := client.UploadArtifact(ctx)
	if err != nil {
		return 0, 0, "", err
	}

	pbMeta := &lucidv1.ArtifactMeta{
		RunId:     job.GetRunId(),
		JobId:     job.GetJobId(),
		StepId:    job.GetStepId(),
		LeaseId:   job.GetLeaseId(),
		Sha256:    digest,
		TotalSize: size,
	}

	buf := make([]byte, artifactChunkSize)
	first := true
	for {
		n, rerr := f.Read(buf)
		if n > 0 || first {
			chunk := &lucidv1.ArtifactChunk{Data: buf[:n]}
			if first {
				chunk.Meta = pbMeta
				first = false
			}
			if serr := stream.Send(chunk); serr != nil {
				return 0, 0, "", serr
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return 0, 0, "", rerr
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		return 0, 0, "", err
	}
	return count, resp.GetSize(), resp.GetSha256(), nil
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
