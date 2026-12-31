// Package container runs pipeline steps inside isolated Docker containers
// with optional CPU/memory limits and clean cancellation.
package container

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

const mountTarget = "/workspace"

// Spec describes one containerized step execution.
type Spec struct {
	Name    string // optional container name suffix (unique name generated if empty)
	Image   string
	Command string
	WorkDir string            // host directory mounted to /workspace
	SubDir  string            // optional relative working directory inside WorkDir
	Env     map[string]string // explicit env vars passed into the container
	CPUs    string            // optional Docker --cpus value (e.g. "0.5", "2")
	Memory  string            // optional Docker --memory value (e.g. "256m", "1g")
}

// BuildArgs constructs the `docker run` argument vector for spec.
func BuildArgs(spec Spec) (containerName string, args []string, err error) {
	if strings.TrimSpace(spec.Image) == "" {
		return "", nil, errors.New("container image cannot be empty")
	}
	if strings.TrimSpace(spec.Command) == "" {
		return "", nil, errors.New("container command cannot be empty")
	}

	containerName = sanitizeName(spec.Name)
	if containerName == "" {
		containerName = "lucid-" + randomHex(6)
	} else if !strings.HasPrefix(containerName, "lucid-") {
		containerName = "lucid-" + containerName
	}

	args = []string{"run", "--rm", "--name", containerName}

	if cpus := strings.TrimSpace(spec.CPUs); cpus != "" {
		args = append(args, "--cpus", cpus)
	}
	if mem := strings.TrimSpace(spec.Memory); mem != "" {
		args = append(args, "--memory", mem)
	}

	if spec.WorkDir != "" {
		absDir, err := filepath.Abs(spec.WorkDir)
		if err != nil {
			return "", nil, fmt.Errorf("resolve workdir: %w", err)
		}
		args = append(args, "-v", absDir+":"+mountTarget)
		wd := mountTarget
		if sub := strings.TrimSpace(spec.SubDir); sub != "" && !filepath.IsAbs(sub) {
			clean := filepath.ToSlash(filepath.Clean(sub))
			if clean == ".." || strings.HasPrefix(clean, "../") {
				return "", nil, fmt.Errorf("subdir %q escapes workspace", sub)
			}
			if clean != "." {
				wd = mountTarget + "/" + clean
			}
		}
		args = append(args, "-w", wd)
	}

	if len(spec.Env) > 0 {
		keys := make([]string, 0, len(spec.Env))
		for k := range spec.Env {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			args = append(args, "-e", k+"="+spec.Env[k])
		}
	}

	args = append(args, spec.Image, "sh", "-c", spec.Command)
	return containerName, args, nil
}

// Run executes spec via `docker run`, streaming stdout/stderr to the provided
// writers and forcefully removing the container if ctx is cancelled.
func Run(ctx context.Context, spec Spec, stdout, stderr io.Writer) error {
	cmd, containerName, err := Command(ctx, spec)
	if err != nil {
		return err
	}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	err = cmd.Run()
	if ctx.Err() != nil {
		forceRemove(containerName)
	}
	return err
}

// Command builds a cancellable *exec.Cmd for spec plus its Docker container name.
// Callers may attach StdoutPipe/StderrPipe or custom writers before calling Start/Run.
func Command(ctx context.Context, spec Spec) (*exec.Cmd, string, error) {
	name, args, err := BuildArgs(spec)
	if err != nil {
		return nil, "", err
	}

	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		// Kill both the docker CLI process group and the running container itself.
		forceRemove(name)
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = 3 * time.Second
	return cmd, name, nil
}

// Available reports whether the Docker daemon is reachable on this machine.
func Available(ctx context.Context) bool {
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, "docker", "info", "--format", "{{.ServerVersion}}")
	return cmd.Run() == nil
}

func forceRemove(name string) {
	if name == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = exec.CommandContext(ctx, "docker", "rm", "-f", name).Run()
}

func sanitizeName(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-.")
}

func randomHex(n int) string {
	buf := make([]byte, n)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
