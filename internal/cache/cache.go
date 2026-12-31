// Package cache implements a local content-addressable SHA-256 artifact cache.
//
// Layout under root:
//   - blobs/<sha256>          raw file contents (deduplicated across steps & runs)
//   - entries/<cacheKey>.json step manifest listing saved output paths, modes, and blob hashes
package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/iabasraza/lucid/internal/dag"
)

// Entry is the persisted metadata for a cached step run.
type Entry struct {
	Key       string      `json:"key"`
	StepID    string      `json:"step_id"`
	CreatedAt time.Time   `json:"created_at"`
	Files     []SavedFile `json:"files"`
}

// SavedFile records one output file relative to the pipeline working directory.
type SavedFile struct {
	RelPath string      `json:"path"`
	Blob    string      `json:"blob"` // SHA-256 hex digest
	Mode    fs.FileMode `json:"mode"`
	Size    int64       `json:"size"`
}

// Summary describes the cache contents for CLI inspection.
type Summary struct {
	Entries     int
	UniqueBlobs int
	TotalBytes  int64
	Items       []Entry
}

// Store manages content-addressable blobs and step manifests on disk.
type Store struct {
	root string
}

// Open initializes the cache directory layout under root.
func Open(root string) (*Store, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("cache root cannot be empty")
	}
	for _, sub := range []string{"blobs", "entries"} {
		if err := os.MkdirAll(filepath.Join(root, sub), 0o755); err != nil {
			return nil, fmt.Errorf("create cache dir: %w", err)
		}
	}
	return &Store{root: root}, nil
}

// ComputeKey computes a deterministic SHA-256 cache key for step from its
// definition, merged environment, upstream step cache keys, and matched input files.
func ComputeKey(workDir string, p *dag.Pipeline, step dag.Step, upstreamKeys map[string]string) (string, error) {
	h := sha256.New()
	writeField := func(label, val string) {
		fmt.Fprintf(h, "%s:%d:%s\n", label, len(val), val)
	}

	writeField("id", step.ID)
	writeField("run", step.Run)
	writeField("dir", step.Dir)
	writeField("image", step.Image)
	writeField("cpus", step.CPUs)
	writeField("memory", step.Memory)

	// Hash sorted pipeline + step env pairs (step overrides pipeline).
	mergedEnv := make(map[string]string, len(p.Env)+len(step.Env))
	for k, v := range p.Env {
		mergedEnv[k] = v
	}
	for k, v := range step.Env {
		mergedEnv[k] = v
	}
	envKeys := make([]string, 0, len(mergedEnv))
	for k := range mergedEnv {
		envKeys = append(envKeys, k)
	}
	slices.Sort(envKeys)
	for _, k := range envKeys {
		writeField("env", k+"="+mergedEnv[k])
	}

	// Hash sorted upstream cache keys so upstream changes cascade downstream.
	deps := slices.Clone(step.Needs)
	slices.Sort(deps)
	for _, dep := range deps {
		writeField("dep", dep+"="+upstreamKeys[dep])
	}

	// Expand and hash output patterns so changing declared outputs invalidates the key.
	outs := slices.Clone(step.Outputs)
	slices.Sort(outs)
	for _, out := range outs {
		writeField("out", out)
	}

	// Hash matched input files (relative path + content digest).
	files, err := expandPatterns(workDir, step.Inputs)
	if err != nil {
		return "", err
	}
	for _, rel := range files {
		abs := filepath.Join(workDir, rel)
		digest, err := hashFile(abs)
		if err != nil {
			return "", fmt.Errorf("hash input %q: %w", rel, err)
		}
		writeField("in", filepath.ToSlash(rel)+"="+digest)
	}

	return hex.EncodeToString(h.Sum(nil)), nil
}

// Restore restores all output files recorded under key into workDir.
// Returns (restoredFileCount, true, nil) on cache hit, or (0, false, nil) on miss.
func (s *Store) Restore(key, workDir string) (int, bool, error) {
	entry, ok, err := s.readEntry(key)
	if err != nil || !ok {
		return 0, false, err
	}

	// Verify every blob exists before touching workDir.
	for _, f := range entry.Files {
		if _, err := os.Stat(s.blobPath(f.Blob)); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return 0, false, nil
			}
			return 0, false, err
		}
	}

	for _, f := range entry.Files {
		dest, err := safeJoin(workDir, f.RelPath)
		if err != nil {
			return 0, false, err
		}
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			return 0, false, err
		}
		if err := copyFileAtomic(s.blobPath(f.Blob), dest, f.Mode); err != nil {
			return 0, false, fmt.Errorf("restore %q: %w", f.RelPath, err)
		}
	}
	return len(entry.Files), true, nil
}

// Save stores all files matched by outputPatterns into content-addressable blobs
// and writes the step manifest atomically under key.
func (s *Store) Save(key, stepID, workDir string, outputPatterns []string) (int, error) {
	files, err := expandPatterns(workDir, outputPatterns)
	if err != nil {
		return 0, err
	}

	saved := make([]SavedFile, 0, len(files))
	for _, rel := range files {
		abs, err := safeJoin(workDir, rel)
		if err != nil {
			return 0, err
		}
		info, err := os.Stat(abs)
		if err != nil {
			return 0, fmt.Errorf("stat output %q: %w", rel, err)
		}
		blobHash, err := s.putBlob(abs)
		if err != nil {
			return 0, fmt.Errorf("store output %q: %w", rel, err)
		}
		saved = append(saved, SavedFile{
			RelPath: filepath.ToSlash(rel),
			Blob:    blobHash,
			Mode:    info.Mode().Perm(),
			Size:    info.Size(),
		})
	}

	entry := Entry{
		Key:       key,
		StepID:    stepID,
		CreatedAt: time.Now().UTC(),
		Files:     saved,
	}
	data, err := json.MarshalIndent(entry, "", "  ")
	if err != nil {
		return 0, err
	}

	manifest := s.entryPath(key)
	tmp := manifest + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return 0, err
	}
	if err := os.Rename(tmp, manifest); err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	return len(saved), nil
}

// List inspects all cache entries and unique blob storage size.
func (s *Store) List() (Summary, error) {
	var sum Summary

	entryFiles, err := os.ReadDir(filepath.Join(s.root, "entries"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return sum, err
	}
	for _, de := range entryFiles {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(s.root, "entries", de.Name()))
		if err != nil {
			return sum, err
		}
		var e Entry
		if err := json.Unmarshal(data, &e); err != nil {
			continue
		}
		sum.Items = append(sum.Items, e)
	}
	slices.SortFunc(sum.Items, func(a, b Entry) int {
		return b.CreatedAt.Compare(a.CreatedAt)
	})
	sum.Entries = len(sum.Items)

	blobs, err := os.ReadDir(filepath.Join(s.root, "blobs"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return sum, err
	}
	for _, de := range blobs {
		if de.IsDir() {
			continue
		}
		info, err := de.Info()
		if err != nil {
			continue
		}
		sum.UniqueBlobs++
		sum.TotalBytes += info.Size()
	}
	return sum, nil
}

// Clean removes all cached entries and blobs.
func (s *Store) Clean() error {
	for _, sub := range []string{"blobs", "entries"} {
		dir := filepath.Join(s.root, sub)
		if err := os.RemoveAll(dir); err != nil {
			return err
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) blobPath(digest string) string {
	return filepath.Join(s.root, "blobs", digest)
}

func (s *Store) entryPath(key string) string {
	return filepath.Join(s.root, "entries", key+".json")
}

func (s *Store) readEntry(key string) (Entry, bool, error) {
	data, err := os.ReadFile(s.entryPath(key))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Entry{}, false, nil
		}
		return Entry{}, false, err
	}
	var e Entry
	if err := json.Unmarshal(data, &e); err != nil {
		return Entry{}, false, nil
	}
	return e, true, nil
}

func (s *Store) putBlob(src string) (string, error) {
	digest, err := hashFile(src)
	if err != nil {
		return "", err
	}
	dest := s.blobPath(digest)
	if _, err := os.Stat(dest); err == nil {
		return digest, nil // content already stored (deduplicated)
	}
	if err := copyFileAtomic(src, dest, 0o644); err != nil {
		return "", err
	}
	return digest, nil
}

func expandPatterns(workDir string, patterns []string) ([]string, error) {
	seen := make(map[string]struct{})
	var out []string

	addFile := func(abs string) error {
		rel, err := filepath.Rel(workDir, abs)
		if err != nil {
			return err
		}
		rel = filepath.Clean(rel)
		if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return fmt.Errorf("path %q escapes working directory", rel)
		}
		if _, ok := seen[rel]; ok {
			return nil
		}
		seen[rel] = struct{}{}
		out = append(out, rel)
		return nil
	}

	for _, pat := range patterns {
		if strings.TrimSpace(pat) == "" {
			continue
		}
		absPat := pat
		if !filepath.IsAbs(absPat) {
			absPat = filepath.Join(workDir, pat)
		}
		matches, err := filepath.Glob(absPat)
		if err != nil {
			return nil, fmt.Errorf("invalid glob pattern %q: %w", pat, err)
		}
		for _, m := range matches {
			info, err := os.Stat(m)
			if err != nil {
				return nil, err
			}
			if !info.IsDir() {
				if err := addFile(m); err != nil {
					return nil, err
				}
				continue
			}
			err = filepath.WalkDir(m, func(path string, d fs.DirEntry, werr error) error {
				if werr != nil {
					return werr
				}
				if d.IsDir() {
					return nil
				}
				return addFile(path)
			})
			if err != nil {
				return nil, err
			}
		}
	}

	slices.Sort(out)
	return out, nil
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func copyFileAtomic(src, dest string, mode fs.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	tmp := dest + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Chmod(tmp, mode); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func safeJoin(root, rel string) (string, error) {
	cleanRoot := filepath.Clean(root)
	dest := filepath.Clean(filepath.Join(cleanRoot, rel))
	if dest != cleanRoot && !strings.HasPrefix(dest, cleanRoot+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes working directory", rel)
	}
	return dest, nil
}
