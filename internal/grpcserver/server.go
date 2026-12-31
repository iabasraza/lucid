// Package grpcserver serves the bidirectional gRPC WorkerService for instant
// job dispatch, live log chunk streaming, cancellation push, and remote
// artifact uploads/downloads.
package grpcserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/iabasraza/lucid/internal/artifacts"
	"github.com/iabasraza/lucid/internal/broker"
	lucidv1 "github.com/iabasraza/lucid/internal/proto/lucidv1"
)

const artifactChunkSize = 64 * 1024

// Options configures the gRPC WorkerService server.
type Options struct {
	Broker    *broker.Broker
	Artifacts *artifacts.Store
	Logger    *slog.Logger
}

// Server implements lucidv1.WorkerServiceServer.
type Server struct {
	lucidv1.UnimplementedWorkerServiceServer

	broker    *broker.Broker
	artifacts *artifacts.Store
	logger    *slog.Logger
}

// New constructs a Server implementation.
func New(opts Options) *Server {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		broker:    opts.Broker,
		artifacts: opts.Artifacts,
		logger:    logger,
	}
}

// NewGRPCServer builds a *grpc.Server with WorkerService registered.
func NewGRPCServer(opts Options, grpcOpts ...grpc.ServerOption) *grpc.Server {
	gs := grpc.NewServer(grpcOpts...)
	lucidv1.RegisterWorkerServiceServer(gs, New(opts))
	return gs
}

// Connect maintains a persistent bidirectional stream with one worker agent.
func (s *Server) Connect(stream lucidv1.WorkerService_ConnectServer) error {
	ctx := stream.Context()

	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	hello := first.GetHello()
	if hello == nil || strings.TrimSpace(hello.GetWorkerId()) == "" {
		return status.Error(codes.InvalidArgument, "first message must be WorkerHello with worker_id")
	}
	workerID := hello.GetWorkerId()
	s.logger.Info("grpc worker connected", "worker_id", workerID)
	defer s.logger.Info("grpc worker disconnected", "worker_id", workerID)

	var (
		sendMu sync.Mutex
		state  struct {
			mu           sync.Mutex
			waitCancel   context.CancelFunc
			activeJobID  string
			activeLease  string
			cancelStopFn context.CancelFunc
		}
	)

	send := func(msg *lucidv1.CoordinatorMessage) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(msg)
	}

	stopWait := func() {
		state.mu.Lock()
		fn := state.waitCancel
		state.waitCancel = nil
		state.mu.Unlock()
		if fn != nil {
			fn()
		}
	}

	stopCancelWatch := func(jobID, leaseID string) {
		state.mu.Lock()
		var fn context.CancelFunc
		if jobID == "" || (state.activeJobID == jobID && state.activeLease == leaseID) {
			fn = state.cancelStopFn
			state.cancelStopFn = nil
			state.activeJobID = ""
			state.activeLease = ""
		}
		state.mu.Unlock()
		if fn != nil {
			fn()
		}
	}

	defer func() {
		stopWait()
		stopCancelWatch("", "")
	}()

	startCancelWatch := func(job *broker.Job) {
		cancelSig, ok := s.broker.CancelSignal(job.ID)
		if !ok {
			return
		}
		watchCtx, stopWatch := context.WithCancel(ctx)
		state.mu.Lock()
		if state.cancelStopFn != nil {
			state.cancelStopFn()
		}
		state.activeJobID = job.ID
		state.activeLease = job.LeaseID
		state.cancelStopFn = stopWatch
		state.mu.Unlock()

		go func() {
			select {
			case <-watchCtx.Done():
				return
			case <-cancelSig:
				_ = send(&lucidv1.CoordinatorMessage{
					Payload: &lucidv1.CoordinatorMessage_Cancel{
						Cancel: &lucidv1.CancelJob{
							JobId:   job.ID,
							LeaseId: job.LeaseID,
							Reason:  "run cancelled",
						},
					},
				})
			}
		}()
	}

	startWaitForJob := func() {
		stopWait()
		waitCtx, cancelWait := context.WithCancel(ctx)
		state.mu.Lock()
		state.waitCancel = cancelWait
		state.mu.Unlock()

		go func() {
			defer cancelWait()
			for {
				if waitCtx.Err() != nil {
					return
				}
				// Fetch notify channel before Claim to guarantee zero missed wakeups.
				notify := s.broker.WorkNotify()
				job, ok := s.broker.Claim(workerID)
				if ok {
					err := send(&lucidv1.CoordinatorMessage{
						Payload: &lucidv1.CoordinatorMessage_Assign{
							Assign: jobToProto(job),
						},
					})
					if err != nil {
						s.logger.Debug("send job assignment failed", "worker_id", workerID, "job_id", job.ID, "err", err)
						return
					}
					startCancelWatch(job)
					return
				}
				select {
				case <-waitCtx.Done():
					return
				case <-notify:
				}
			}
		}()
	}

	for {
		msg, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return err
		}

		switch p := msg.Payload.(type) {
		case *lucidv1.WorkerMessage_Ready:
			startWaitForJob()

		case *lucidv1.WorkerMessage_Heartbeat:
			hb := p.Heartbeat
			resp, err := s.broker.Heartbeat(hb.GetJobId(), hb.GetLeaseId(), workerID)
			if err != nil {
				_ = send(&lucidv1.CoordinatorMessage{
					Payload: &lucidv1.CoordinatorMessage_HeartbeatAck{
						HeartbeatAck: &lucidv1.HeartbeatAck{JobId: hb.GetJobId(), Ok: false},
					},
				})
				continue
			}
			_ = send(&lucidv1.CoordinatorMessage{
				Payload: &lucidv1.CoordinatorMessage_HeartbeatAck{
					HeartbeatAck: &lucidv1.HeartbeatAck{
						JobId:     hb.GetJobId(),
						Ok:        resp.OK,
						Cancelled: resp.Cancelled,
					},
				},
			})

		case *lucidv1.WorkerMessage_LogChunk:
			lc := p.LogChunk
			for _, line := range lc.GetLines() {
				if err := s.broker.AppendLog(lc.GetJobId(), lc.GetLeaseId(), lc.GetStream(), line); err != nil {
					s.logger.Debug("append log chunk failed", "worker_id", workerID, "job_id", lc.GetJobId(), "err", err)
					break
				}
			}

		case *lucidv1.WorkerMessage_Complete:
			jc := p.Complete
			stopCancelWatch(jc.GetJobId(), jc.GetLeaseId())
			err := s.broker.Complete(jc.GetJobId(), jc.GetLeaseId(), broker.CompleteRequest{
				LeaseID:  jc.GetLeaseId(),
				Status:   broker.JobStatus(jc.GetStatus()),
				ExitCode: int(jc.GetExitCode()),
				Error:    jc.GetError(),
			})
			if err != nil {
				s.logger.Debug("complete job failed", "worker_id", workerID, "job_id", jc.GetJobId(), "err", err)
			}

		case *lucidv1.WorkerMessage_Hello:
			// Ignore duplicate hello frames.
		}
	}
}

// UploadArtifact streams a tar.gz step archive into the coordinator artifact store.
func (s *Server) UploadArtifact(stream lucidv1.WorkerService_UploadArtifactServer) error {
	if s.artifacts == nil {
		return status.Error(codes.FailedPrecondition, "artifact store not configured")
	}

	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Error(codes.InvalidArgument, "empty artifact stream")
		}
		return err
	}
	meta := first.GetMeta()
	if meta == nil || strings.TrimSpace(meta.GetRunId()) == "" || strings.TrimSpace(meta.GetStepId()) == "" {
		return status.Error(codes.InvalidArgument, "first artifact chunk must include run_id and step_id meta")
	}

	pr, pw := io.Pipe()
	type putResult struct {
		meta artifacts.Meta
		err  error
	}
	resCh := make(chan putResult, 1)
	go func() {
		stored, perr := s.artifacts.Put(meta.GetRunId(), meta.GetStepId(), meta.GetJobId(), meta.GetSha256(), pr)
		if perr != nil {
			_ = pr.CloseWithError(perr)
		} else {
			_ = pr.Close()
		}
		resCh <- putResult{meta: stored, err: perr}
	}()

	writeErr := func(err error) error {
		_ = pw.CloseWithError(err)
		<-resCh
		return err
	}

	if data := first.GetData(); len(data) > 0 {
		if _, err := pw.Write(data); err != nil {
			res := <-resCh
			if res.err != nil {
				return status.Errorf(codes.Internal, "store artifact: %v", res.err)
			}
			return status.Errorf(codes.Internal, "pipe write: %v", err)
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
					return status.Errorf(codes.Internal, "store artifact: %v", res.err)
				}
				return status.Errorf(codes.Internal, "pipe write: %v", err)
			}
		}
	}

	_ = pw.Close()
	res := <-resCh
	if res.err != nil {
		if strings.Contains(res.err.Error(), "sha256 mismatch") {
			return status.Error(codes.DataLoss, res.err.Error())
		}
		return status.Errorf(codes.InvalidArgument, "store artifact: %v", res.err)
	}

	return stream.SendAndClose(&lucidv1.UploadArtifactResponse{
		Sha256: res.meta.SHA256,
		Size:   res.meta.Size,
	})
}

// DownloadArtifact streams a stored tar.gz step archive to a worker.
func (s *Server) DownloadArtifact(req *lucidv1.DownloadArtifactRequest, stream lucidv1.WorkerService_DownloadArtifactServer) error {
	if s.artifacts == nil {
		return status.Error(codes.FailedPrecondition, "artifact store not configured")
	}
	if req.GetRunId() == "" || req.GetStepId() == "" {
		return status.Error(codes.InvalidArgument, "run_id and step_id are required")
	}

	meta, rc, err := s.artifacts.OpenArtifact(req.GetRunId(), req.GetStepId())
	if err != nil {
		if errors.Is(err, artifacts.ErrNotFound) {
			return status.Errorf(codes.NotFound, "artifact not found for run=%s step=%s", req.GetRunId(), req.GetStepId())
		}
		return status.Errorf(codes.Internal, "open artifact: %v", err)
	}
	defer rc.Close()

	pbMeta := &lucidv1.ArtifactMeta{
		RunId:     meta.RunID,
		JobId:     meta.JobID,
		StepId:    meta.StepID,
		Sha256:    meta.SHA256,
		TotalSize: meta.Size,
	}

	buf := make([]byte, artifactChunkSize)
	first := true
	for {
		n, rerr := rc.Read(buf)
		if n > 0 || first {
			chunk := &lucidv1.ArtifactChunk{
				Data: buf[:n],
			}
			if first {
				chunk.Meta = pbMeta
				first = false
			}
			if err := stream.Send(chunk); err != nil {
				return err
			}
		}
		if errors.Is(rerr, io.EOF) {
			return nil
		}
		if rerr != nil {
			return status.Errorf(codes.Internal, "read artifact: %v", rerr)
		}
	}
}

func jobToProto(j *broker.Job) *lucidv1.JobAssignment {
	var leaseUntil int64
	if !j.LeaseUntil.IsZero() {
		leaseUntil = j.LeaseUntil.UnixNano()
	}
	return &lucidv1.JobAssignment{
		JobId:              j.ID,
		RunId:              j.RunID,
		StepId:             j.StepID,
		Command:            j.Command,
		Dir:                j.Dir,
		Env:                j.Env,
		TimeoutNs:          int64(j.Timeout),
		Needs:              j.Needs,
		Image:              j.Image,
		Cpus:               j.CPUs,
		Memory:             j.Memory,
		Inputs:             j.Inputs,
		Outputs:            j.Outputs,
		Attempt:            int32(j.Attempt),
		MaxAttempts:        int32(j.MaxAttempts),
		LeaseId:            j.LeaseID,
		LeaseUntilUnixNano: leaseUntil,
	}
}
