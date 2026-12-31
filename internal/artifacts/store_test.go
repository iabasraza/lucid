package artifacts

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"
)

func TestPackPutOpenExtract(t *testing.T) {
	storeDir := t.TempDir()
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	binDir := filepath.Join(srcDir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := []byte("#!/bin/sh\necho built\n")
	if err := os.WriteFile(filepath.Join(binDir, "app"), payload, 0o755); err != nil {
		t.Fatal(err)
	}

	archivePath := filepath.Join(t.TempDir(), "out.tar.gz")
	digest, size, count, err := Pack(srcDir, []string{"bin/app"}, archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 || size == 0 || digest == "" {
		t.Fatalf("unexpected pack result: count=%d size=%d digest=%q", count, size, digest)
	}

	store, err := Open(storeDir)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	meta, err := store.Put("run-1", "build", "job-1", digest, f)
	if err != nil {
		t.Fatal(err)
	}
	if meta.SHA256 != digest || meta.Size != size {
		t.Fatalf("meta mismatch: %+v", meta)
	}

	// Open and extract into a clean worker directory.
	gotMeta, rc, err := store.OpenArtifact("run-1", "build")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if gotMeta.SHA256 != digest {
		t.Fatalf("got digest %q, want %q", gotMeta.SHA256, digest)
	}
	extracted, err := Extract(rc, dstDir)
	if err != nil {
		t.Fatal(err)
	}
	if extracted != 1 {
		t.Fatalf("extracted = %d, want 1", extracted)
	}
	gotBytes, err := os.ReadFile(filepath.Join(dstDir, "bin", "app"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatalf("content mismatch: %q", gotBytes)
	}
	info, err := os.Stat(filepath.Join(dstDir, "bin", "app"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected executable bit preserved, got mode %v", info.Mode().Perm())
	}
}

func TestExtractRejectsTraversal(t *testing.T) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "../evil.txt", Mode: 0o644, Size: 3})
	_, _ = tw.Write([]byte("bad"))
	_ = tw.Close()
	_ = gz.Close()

	if _, err := Extract(&buf, t.TempDir()); err == nil {
		t.Fatal("expected traversal error")
	}
}
