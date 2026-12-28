package runner

import (
	"bytes"
	"fmt"
	"io"
	"sync"
)

// sharedLog coordinates concurrent line writes from multiple steps so output
// never interleaves mid-line.
type sharedLog struct {
	mu  sync.Mutex
	out io.Writer
}

func newSharedLog(out io.Writer) *sharedLog {
	if out == nil {
		out = io.Discard
	}
	return &sharedLog{out: out}
}

func (l *sharedLog) writeLine(prefix string, line []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = fmt.Fprintf(l.out, "%s %s\n", prefix, line)
}

// prefixedWriter buffers bytes until '\n' and flushes complete lines to sharedLog.
type prefixedWriter struct {
	log    *sharedLog
	prefix string
	buf    bytes.Buffer
}

func newPrefixedWriter(log *sharedLog, prefix string) *prefixedWriter {
	return &prefixedWriter{log: log, prefix: prefix}
}

func (w *prefixedWriter) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		idx := bytes.IndexByte(p, '\n')
		if idx < 0 {
			w.buf.Write(p)
			break
		}
		w.buf.Write(p[:idx])
		line := bytes.TrimSuffix(w.buf.Bytes(), []byte{'\r'})
		w.log.writeLine(w.prefix, line)
		w.buf.Reset()
		p = p[idx+1:]
	}
	return total, nil
}

// Flush emits any trailing partial line that did not end with '\n'.
func (w *prefixedWriter) Flush() {
	if w.buf.Len() == 0 {
		return
	}
	line := bytes.TrimSuffix(w.buf.Bytes(), []byte{'\r'})
	w.log.writeLine(w.prefix, line)
	w.buf.Reset()
}
