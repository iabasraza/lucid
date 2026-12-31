package container

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBuildArgs(t *testing.T) {
	dir := t.TempDir()
	name, args, err := BuildArgs(Spec{
		Name:    "job/123 step!",
		Image:   "alpine:3.20",
		Command: "echo hi",
		WorkDir: dir,
		SubDir:  "sub/dir",
		CPUs:    "0.5",
		Memory:  "128m",
		Env:     map[string]string{"B": "2", "A": "1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(name, "lucid-") {
		t.Fatalf("expected lucid- prefix, got %q", name)
	}

	joined := strings.Join(args, " ")
	for _, want := range []string{
		"run --rm --name " + name,
		"--cpus 0.5",
		"--memory 128m",
		"-v " + dir + ":/workspace",
		"-w /workspace/sub/dir",
		"-e A=1 -e B=2",
		"alpine:3.20 sh -c echo hi",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("args %q missing %q", joined, want)
		}
	}
}

func TestBuildArgsRejectsEscape(t *testing.T) {
	_, _, err := BuildArgs(Spec{
		Image:   "alpine:3.20",
		Command: "true",
		WorkDir: t.TempDir(),
		SubDir:  "../escape",
	})
	if err == nil {
		t.Fatal("expected error for escaping subdir")
	}
}

func TestDockerRunIntegration(t *testing.T) {
	if !Available(context.Background()) {
		t.Skip("docker daemon not available")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "in.txt"), []byte("hello-docker"), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	err := Run(ctx, Spec{
		Image:   "alpine:latest",
		Command: "cat in.txt && echo -n -$GREETING > out.txt",
		WorkDir: dir,
		Env:     map[string]string{"GREETING": "ok"},
		CPUs:    "0.5",
		Memory:  "64m",
	}, &out, &errBuf)
	if err != nil {
		t.Fatalf("docker run failed: %v (stderr: %s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "hello-docker") {
		t.Fatalf("unexpected stdout: %q", out.String())
	}
	got, err := os.ReadFile(filepath.Join(dir, "out.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "-ok" {
		t.Fatalf("out.txt = %q, want %q", string(got), "-ok")
	}
}
