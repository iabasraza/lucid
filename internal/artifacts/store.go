// Package artifacts implements content-addressable remote artifact storage
// and safe tar.gz packing/extraction for distributed pipeline steps.
package artifacts

import (
	"archive/tar"
	"compress/gzip"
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
	"sync"
	"time"
)

// ErrNotFound is returned when no artifact exists for a given run and step.
var ErrNotFound = errors.New("artifact not found")

// Meta describes a stored step output archive.
type Meta struct {
	RunID     string    `json:"run_id"`
	StepID    string    `json:"step_id"`
	JobID     string    `json:"job_id,omitempty"`
	SHA256    string    `json:"sha256"`
	Size      int64     `json:"size"`
	CreatedAt time.Time `json:"created_at"`
}

// Store persists tar.gz step artifacts deduplicated by SHA-256 digest.
//
// Layout under root:
//   - blobs/<sha256>                 raw tar.gz archive
//   - runs/<runID>/<stepID>.json     manifest pointing to blob digest
type Store struct {
	mu   sync.Mutex
	root string
}

// Open initializes an artifact store under root.
func Open(root string) (*Store, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("artifact store root cannot be empty")
	}
	for _, sub := range []string{"blobs", "runs"} {
		if err := os.MkdirAll(filepath.Join(root, sub), 0o755); err != nil {
			return nil, fmt.Errorf("create artifact dir: %w", err)
		}
	}
	return &Store{root: root}, nil
}

// Put streams an archive from r, verifies expectedSHA256 when provided,
// deduplicates it by SHA-256, and binds it to (runID, stepID).
func (s *Store) Put(runID, stepID, jobID, expectedSHA256 string, r io.Reader) (Meta, error) {
	if !safeSegment(runID) || !safeSegment(stepID) {
		return Meta{}, fmt.Errorf("invalid run_id %q or step_id %q", runID, stepID)
	}

	tmp, err := os.CreateTemp(filepath.Join(s.root, "blobs"), "upload-*.tmp")
	if err != nil {
		return Meta{}, err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	h := sha256.New()
	size, err := io.Copy(io.MultiWriter(tmp, h), r)
	if err != nil {
		_ = tmp.Close()
		return Meta{}, err
	}
	if err := tmp.Close(); err != nil {
		return Meta{}, err
	}

	digest := hex.EncodeToString(h.Sum(nil))
	if expectedSHA256 != "" && !strings.EqualFold(expectedSHA256, digest) {
		return Meta{}, fmt.Errorf("artifact sha256 mismatch: got %s, want %s", digest, expectedSHA256)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	blobPath := filepath.Join(s.root, "blobs", digest)
	if _, err := os.Stat(blobPath); errors.Is(err, os.ErrNotExist) {
		if err := os.Rename(tmpPath, blobPath); err != nil {
			return Meta{}, err
		}
		cleanup = false
	}

	meta := Meta{
		RunID:     runID,
		StepID:    stepID,
		JobID:     jobID,
		SHA256:    digest,
		Size:      size,
		CreatedAt: time.Now().UTC(),
	}
	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return Meta{}, err
	}
	runDir := filepath.Join(s.root, "runs", runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return Meta{}, err
	}
	manifest := filepath.Join(runDir, stepID+".json")
	mtmp := manifest + ".tmp"
	if err := os.WriteFile(mtmp, data, 0o644); err != nil {
		return Meta{}, err
	}
	if err := os.Rename(mtmp, manifest); err != nil {
		_ = os.Remove(mtmp)
		return Meta{}, err
	}
	return meta, nil
}

// OpenArtifact returns the metadata and an open reader for (runID, stepID).
func (s *Store) OpenArtifact(runID, stepID string) (Meta, io.ReadCloser, error) {
	if !safeSegment(runID) || !safeSegment(stepID) {
		return Meta{}, nil, ErrNotFound
	}
	manifest := filepath.Join(s.root, "runs", runID, stepID+".json")
	data, err := os.ReadFile(manifest)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Meta{}, nil, ErrNotFound
		}
		return Meta{}, nil, err
	}
	var meta Meta
	if err := json.Unmarshal(data, &meta); err != nil {
		return Meta{}, nil, err
	}
	f, err := os.Open(filepath.Join(s.root, "blobs", meta.SHA256))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Meta{}, nil, ErrNotFound
		}
		return Meta{}, nil, err
	}
	return meta, f, nil
}

// Pack writes a tar.gz archive of all files matching patterns relative to workDir
// to dstPath, returning the SHA-256 hex digest, byte size, and packed file count.
func Pack(workDir string, patterns []string, dstPath string) (digest string, size int64, count int, err error) {
	files, err := expandPatterns(workDir, patterns)
	if err != nil {
		return "", 0, 0, err
	}
	if len(files) == 0 {
		return "", 0, 0, nil
	}

	out, err := os.Create(dstPath)
	if err != nil {
		return "", 0, 0, err
	}
	defer func() {
		if err != nil {
			_ = out.Close()
			_ = os.Remove(dstPath)
		}
	}()

	h := sha256.New()
	mw := io.MultiWriter(out, h)
	gz := gzip.NewWriter(mw)
	tw := tar.NewWriter(gz)

	for _, rel := range files {
		abs, jerr := safeJoin(workDir, rel)
		if jerr != nil {
			return "", 0, 0, jerr
		}
		info, serr := os.Stat(abs)
		if serr != nil {
			return "", 0, 0, serr
		}
		hdr := &tar.Header{
			Name:    filepath.ToSlash(rel),
			Mode:    int64(info.Mode().Perm()),
			Size:    info.Size(),
			ModTime: info.ModTime(),
		}
		if werr := tw.WriteHeader(hdr); werr != nil {
			return "", 0, 0, werr
		}
		f, oerr := os.Open(abs)
		if oerr != nil {
			return "", 0, 0, oerr
		}
		_, cerr := io.Copy(tw, f)
		_ = f.Close()
		if cerr != nil {
			return "", 0, 0, cerr
		}
		count++
	}

	if err = tw.Close(); err != nil {
		return "", 0, 0, err
	}
	if err = gz.Close(); err != nil {
		return "", 0, 0, err
	}
	if err = out.Close(); err != nil {
		return "", 0, 0, err
	}

	stat, err := os.Stat(dstPath)
	if err != nil {
		return "", 0, 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), stat.Size(), count, nil
}

// Extract safely unpacks a tar.gz stream from r into destDir, rejecting
// path traversal, absolute paths, and non-regular entries.
func Extract(r io.Reader, destDir string) (int, error) {
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return 0, err
	}
	gz, err := gzip.NewReader(r)
	if err != nil {
		return 0, err
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	count := 0
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return count, nil
		}
		if err != nil {
			return count, err
		}
		if filepath.IsAbs(hdr.Name) {
			return count, fmt.Errorf("artifact entry %q has absolute path", hdr.Name)
		}
		target, err := safeJoin(destDir, filepath.FromSlash(hdr.Name))
		if err != nil {
			return count, err
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return count, err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return count, err
			}
			mode := fs.FileMode(hdr.Mode).Perm()
			if mode == 0 {
				mode = 0o644
			}
			tmp := target + ".tmp"
			f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				return count, err
			}
			if _, err := io.Copy(f, tr); err != nil {
				_ = f.Close()
				_ = os.Remove(tmp)
				return count, err
			}
			if err := f.Close(); err != nil {
				_ = os.Remove(tmp)
				return count, err
			}
			if err := os.Chmod(tmp, mode); err != nil {
				_ = os.Remove(tmp)
				return count, err
			}
			if err := os.Rename(tmp, target); err != nil {
				_ = os.Remove(tmp)
				return count, err
			}
			count++
		default:
			return count, fmt.Errorf("unsupported tar entry type %d for %q", hdr.Typeflag, hdr.Name)
		}
	}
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
				if werr != nil || d.IsDir() {
					return werr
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

func safeJoin(root, rel string) (string, error) {
	cleanRoot := filepath.Clean(root)
	dest := filepath.Clean(filepath.Join(cleanRoot, rel))
	if dest != cleanRoot && !strings.HasPrefix(dest, cleanRoot+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes directory", rel)
	}
	return dest, nil
}

func safeSegment(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	return !strings.ContainsAny(s, "/\\\x00")
}
