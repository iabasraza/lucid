package cache

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/iabasraza/lucid/internal/dag"
)

func TestComputeKeyDeterminismAndInvalidation(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "main.txt")
	if err := os.WriteFile(src, []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}

	p := &dag.Pipeline{Name: "demo", Env: map[string]string{"MODE": "dev"}}
	step := dag.Step{ID: "build", Needs: []string{"prev"}, Run: "echo build", Inputs: []string{"main.txt"}, Outputs: []string{"out.txt"}}

	k1, err := ComputeKey(dir, p, step, map[string]string{"prev": "aaa"})
	if err != nil {
		t.Fatal(err)
	}
	k2, err := ComputeKey(dir, p, step, map[string]string{"prev": "aaa"})
	if err != nil {
		t.Fatal(err)
	}
	if k1 != k2 {
		t.Fatalf("expected deterministic key: %s != %s", k1, k2)
	}

	// Changing input file content invalidates the key.
	if err := os.WriteFile(src, []byte("v2"), 0o644); err != nil {
		t.Fatal(err)
	}
	k3, err := ComputeKey(dir, p, step, map[string]string{"prev": "aaa"})
	if err != nil {
		t.Fatal(err)
	}
	if k3 == k1 {
		t.Fatal("expected input change to alter cache key")
	}

	// Changing upstream cache key invalidates the key.
	k4, err := ComputeKey(dir, p, step, map[string]string{"prev": "bbb"})
	if err != nil {
		t.Fatal(err)
	}
	if k4 == k3 {
		t.Fatal("expected upstream key change to alter cache key")
	}
}

func TestSaveRestoreDedupListAndClean(t *testing.T) {
	workDir := t.TempDir()
	cacheDir := filepath.Join(t.TempDir(), "cache")

	cs, err := Open(cacheDir)
	if err != nil {
		t.Fatal(err)
	}

	outA := filepath.Join(workDir, "bin", "tool")
	if err := os.MkdirAll(filepath.Dir(outA), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outA, []byte("#!/bin/sh\necho hi\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	outB := filepath.Join(workDir, "bin", "tool-copy")
	if err := os.WriteFile(outB, []byte("#!/bin/sh\necho hi\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	n, err := cs.Save("key1", "build", workDir, []string{"bin/tool", "bin/tool-copy"})
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("saved %d files, want 2", n)
	}

	// Identical content across two files must deduplicate to a single blob.
	sum, err := cs.List()
	if err != nil {
		t.Fatal(err)
	}
	if sum.Entries != 1 || sum.UniqueBlobs != 1 {
		t.Fatalf("unexpected cache summary: %+v", sum)
	}

	// Remove outputs and restore from cache; verify executable bit is preserved.
	if err := os.RemoveAll(filepath.Join(workDir, "bin")); err != nil {
		t.Fatal(err)
	}
	restored, hit, err := cs.Restore("key1", workDir)
	if err != nil || !hit || restored != 2 {
		t.Fatalf("Restore got (%d, %v, %v), want (2, true, nil)", restored, hit, err)
	}
	info, err := os.Stat(outA)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected executable bit preserved, got %v", info.Mode().Perm())
	}

	if err := cs.Clean(); err != nil {
		t.Fatal(err)
	}
	sum, err = cs.List()
	if err != nil {
		t.Fatal(err)
	}
	if sum.Entries != 0 || sum.UniqueBlobs != 0 {
		t.Fatalf("expected empty cache after Clean, got %+v", sum)
	}
}
