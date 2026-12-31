// Package runner executes validated DAG pipelines concurrently with live log
// prefixing, content-addressable caching, timeouts, and process-group cancellation.
package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"time"

	"github.com/iabasraza/lucid/internal/cache"
	"github.com/iabasraza/lucid/internal/container"
	"github.com/iabasraza/lucid/internal/dag"
)

// Status describes the terminal state of a step execution.
type Status string

const (
	StatusSucceeded Status = "succeeded"
	StatusCached    Status = "cached"
	StatusFailed    Status = "failed"
	StatusTimedOut  Status = "timed_out"
	StatusCancelled Status = "cancelled"
	StatusSkipped   Status = "skipped"
)

// StepResult captures the outcome and timing of one step.
type StepResult struct {
	ID       string
	Status   Status
	ExitCode int
	Duration time.Duration
	CacheKey string
	Err      error
}

// RunResult summarizes an entire pipeline execution.
type RunResult struct {
	Pipeline string
	Steps    map[string]StepResult
	Order    []string
	Duration time.Duration
}

// OK reports whether every step succeeded or hit cache.
func (r *RunResult) OK() bool {
	for _, res := range r.Steps {
		if res.Status != StatusSucceeded && res.Status != StatusCached {
			return false
		}
	}
	return true
}

// Options configures a pipeline run.
type Options struct {
	MaxParallel int
	WorkDir     string
	Output      io.Writer
	FailFast    bool
	Cache       *cache.Store
	NoCache     bool
}

// Runner executes a dag.Graph using a dependency-driven event loop.
// Steps start as soon as their own dependencies succeed — they do not wait on
// unrelated steps in the same topological wave.
type Runner struct {
	opts Options
}

// New constructs a Runner with sensible defaults.
func New(opts Options) *Runner {
	if opts.MaxParallel <= 0 {
		opts.MaxParallel = max(1, runtime.NumCPU())
	}
	if opts.Output == nil {
		opts.Output = os.Stdout
	}
	return &Runner{opts: opts}
}

// Run executes g until all steps finish or ctx is cancelled.
func (r *Runner) Run(ctx context.Context, g *dag.Graph) (*RunResult, error) {
	if g == nil {
		return nil, errors.New("graph cannot be nil")
	}

	startAll := time.Now()
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	log := newSharedLog(r.opts.Output)

	maxIDLen := 0
	for id := range g.Steps {
		if len(id) > maxIDLen {
			maxIDLen = len(id)
		}
	}

	remainingDeps := make(map[string]int, len(g.Steps))
	upstreamFailed := make(map[string]bool, len(g.Steps))
	stepKeys := make(map[string]string, len(g.Steps))
	var ready []string
	for id, deg := range g.InDegree {
		remainingDeps[id] = deg
		if deg == 0 {
			ready = append(ready, id)
		}
	}
	slices.Sort(ready)

	results := make(map[string]StepResult, len(g.Steps))
	doneCh := make(chan StepResult, len(g.Steps))
	running := 0

	var markSkipped func(id string, reason string)
	markSkipped = func(id string, reason string) {
		if _, already := results[id]; already {
			return
		}
		res := StepResult{
			ID:     id,
			Status: StatusSkipped,
			Err:    errors.New(reason),
		}
		results[id] = res
		log.writeLine(formatPrefix(id, maxIDLen, false), []byte("SKIPPED ("+reason+")"))
		for _, child := range g.Dependents[id] {
			upstreamFailed[child] = true
			remainingDeps[child]--
			if remainingDeps[child] == 0 {
				markSkipped(child, "upstream step failed")
			}
		}
	}

	launch := func(id string) {
		step := g.Steps[id]
		upKeys := make(map[string]string, len(step.Needs))
		for _, dep := range step.Needs {
			upKeys[dep] = stepKeys[dep]
		}
		running++
		go func() {
			doneCh <- r.execStep(runCtx, g.Pipeline, step, upKeys, maxIDLen, log)
		}()
	}

	// Main single-goroutine scheduler loop: owns remainingDeps, ready, and results
	// with zero locks required.
	for len(results) < len(g.Steps) {
		for len(ready) > 0 && running < r.opts.MaxParallel {
			id := ready[0]
			ready = ready[1:]

			if upstreamFailed[id] {
				markSkipped(id, "upstream step failed")
				continue
			}
			if runCtx.Err() != nil {
				markSkipped(id, "run cancelled")
				continue
			}
			launch(id)
		}

		if len(results) == len(g.Steps) {
			break
		}
		if running == 0 {
			return nil, errors.New("scheduler stalled with no running steps")
		}

		res := <-doneCh
		running--
		results[res.ID] = res
		if res.CacheKey != "" {
			stepKeys[res.ID] = res.CacheKey
		}

		ok := res.Status == StatusSucceeded || res.Status == StatusCached
		if !ok && r.opts.FailFast {
			cancelRun()
		}

		for _, child := range g.Dependents[res.ID] {
			if !ok {
				upstreamFailed[child] = true
			}
			remainingDeps[child]--
			if remainingDeps[child] == 0 {
				if upstreamFailed[child] {
					markSkipped(child, "upstream step failed")
				} else if runCtx.Err() != nil {
					markSkipped(child, "run cancelled")
				} else {
					ready = append(ready, child)
					slices.Sort(ready)
				}
			}
		}
	}

	return &RunResult{
		Pipeline: g.Pipeline.Name,
		Steps:    results,
		Order:    slices.Clone(g.Order),
		Duration: time.Since(startAll),
	}, nil
}

func (r *Runner) execStep(parent context.Context, p *dag.Pipeline, step dag.Step, upstreamKeys map[string]string, maxIDLen int, log *sharedLog) StepResult {
	start := time.Now()
	outPrefix := formatPrefix(step.ID, maxIDLen, false)
	errPrefix := formatPrefix(step.ID, maxIDLen, true)

	workDir := r.opts.WorkDir
	if workDir == "" {
		if wd, err := os.Getwd(); err == nil {
			workDir = wd
		}
	}

	cacheEnabled := r.opts.Cache != nil && !r.opts.NoCache && (len(step.Inputs) > 0 || len(step.Outputs) > 0)
	var cacheKey string
	if cacheEnabled {
		key, err := cache.ComputeKey(workDir, p, step, upstreamKeys)
		if err != nil {
			log.writeLine(errPrefix, fmt.Appendf(nil, "CACHE KEY ERROR: %v (running uncached)", err))
			cacheEnabled = false
		} else {
			cacheKey = key
			if n, hit, err := r.opts.Cache.Restore(cacheKey, workDir); err != nil {
				log.writeLine(errPrefix, fmt.Appendf(nil, "CACHE RESTORE ERROR: %v (running uncached)", err))
			} else if hit {
				dur := time.Since(start)
				msg := fmt.Sprintf("CACHED (%s) in %s", cacheKey[:8], dur.Round(time.Millisecond))
				if n > 0 {
					msg = fmt.Sprintf("CACHED (%s, restored %d file(s)) in %s", cacheKey[:8], n, dur.Round(time.Millisecond))
				}
				log.writeLine(outPrefix, []byte(msg))
				return StepResult{
					ID:       step.ID,
					Status:   StatusCached,
					Duration: dur,
					CacheKey: cacheKey,
				}
			}
		}
	}

	log.writeLine(outPrefix, []byte("START "+step.Run))

	stepCtx := parent
	var cancel context.CancelFunc
	if step.ParsedTimeout > 0 {
		stepCtx, cancel = context.WithTimeout(parent, step.ParsedTimeout)
		defer cancel()
	}

	stdoutW := newPrefixedWriter(log, outPrefix)
	stderrW := newPrefixedWriter(log, errPrefix)

	var err error
	if step.Image != "" {
		log.writeLine(outPrefix, fmt.Appendf(nil, "IMAGE %s", step.Image))
		stepEnv := make(map[string]string, len(p.Env)+len(step.Env))
		for k, v := range p.Env {
			stepEnv[k] = v
		}
		for k, v := range step.Env {
			stepEnv[k] = v
		}
		err = container.Run(stepCtx, container.Spec{
			Name:    step.ID + "-" + fmt.Sprintf("%d", time.Now().UnixNano()),
			Image:   step.Image,
			Command: step.Run,
			WorkDir: workDir,
			SubDir:  step.Dir,
			Env:     stepEnv,
			CPUs:    step.CPUs,
			Memory:  step.Memory,
		}, stdoutW, stderrW)
	} else {
		cmd := exec.CommandContext(stepCtx, "sh", "-c", step.Run)
		// Put the shell and any child processes it spawns into their own process group
		// so cancellation kills the entire tree instead of leaving orphan processes.
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error {
			if cmd.Process == nil {
				return nil
			}
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		cmd.WaitDelay = 2 * time.Second

		if dir := resolveDir(workDir, step.Dir); dir != "" {
			cmd.Dir = dir
		}

		cmd.Env = mergeEnv(os.Environ(), p.Env, step.Env)
		cmd.Stdout = stdoutW
		cmd.Stderr = stderrW
		err = cmd.Run()
	}
	stdoutW.Flush()
	stderrW.Flush()

	dur := time.Since(start)
	res := StepResult{
		ID:       step.ID,
		Duration: dur,
		CacheKey: cacheKey,
		Err:      err,
	}

	switch {
	case err == nil:
		res.Status = StatusSucceeded
		if cacheEnabled && cacheKey != "" {
			if n, cerr := r.opts.Cache.Save(cacheKey, step.ID, workDir, step.Outputs); cerr != nil {
				log.writeLine(errPrefix, fmt.Appendf(nil, "CACHE SAVE ERROR: %v", cerr))
			} else if n > 0 {
				log.writeLine(outPrefix, fmt.Appendf(nil, "SAVED %d output file(s) to cache (%s)", n, cacheKey[:8]))
			}
		}
		log.writeLine(outPrefix, fmt.Appendf(nil, "DONE in %s", dur.Round(time.Millisecond)))
	case step.ParsedTimeout > 0 && errors.Is(stepCtx.Err(), context.DeadlineExceeded):
		res.Status = StatusTimedOut
		res.ExitCode = exitCode(err)
		log.writeLine(errPrefix, fmt.Appendf(nil, "TIMED OUT after %s", step.ParsedTimeout))
	case errors.Is(parent.Err(), context.Canceled):
		res.Status = StatusCancelled
		res.ExitCode = exitCode(err)
		log.writeLine(errPrefix, []byte("CANCELLED"))
	default:
		res.Status = StatusFailed
		res.ExitCode = exitCode(err)
		log.writeLine(errPrefix, fmt.Appendf(nil, "FAILED (exit %d) in %s", res.ExitCode, dur.Round(time.Millisecond)))
	}

	return res
}

func formatPrefix(id string, width int, isErr bool) string {
	if isErr {
		return fmt.Sprintf("[%-*s!]", width, id)
	}
	return fmt.Sprintf("[%-*s ]", width, id)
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

func mergeEnv(base []string, layers ...map[string]string) []string {
	total := len(base)
	for _, m := range layers {
		total += len(m)
	}
	out := make([]string, 0, total)
	out = append(out, base...)
	for _, m := range layers {
		for k, v := range m {
			out = append(out, k+"="+v)
		}
	}
	return out
}

func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}
