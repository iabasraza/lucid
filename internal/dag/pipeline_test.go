package dag

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseDiamondDAG(t *testing.T) {
	input := `
name: diamond
steps:
  - id: a
    run: echo a
  - id: b
    needs: [a]
    run: echo b
    timeout: 10s
  - id: c
    needs: [a, a]
    run: echo c
  - id: d
    needs: [c, b]
    run: echo d
`
	g, err := Parse([]byte(input))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if g.Pipeline.Name != "diamond" {
		t.Fatalf("got name %q, want diamond", g.Pipeline.Name)
	}
	if len(g.Waves) != 3 {
		t.Fatalf("got %d waves (%v), want 3", len(g.Waves), g.Waves)
	}
	if !slices.Equal(g.Waves[0], []string{"a"}) {
		t.Fatalf("wave 0 = %v, want [a]", g.Waves[0])
	}
	if !slices.Equal(g.Waves[1], []string{"b", "c"}) {
		t.Fatalf("wave 1 = %v, want [b c]", g.Waves[1])
	}
	if !slices.Equal(g.Waves[2], []string{"d"}) {
		t.Fatalf("wave 2 = %v, want [d]", g.Waves[2])
	}
	if g.Steps["b"].ParsedTimeout != 10*time.Second {
		t.Fatalf("timeout = %v, want 10s", g.Steps["b"].ParsedTimeout)
	}
	if g.InDegree["c"] != 1 {
		t.Fatalf("duplicate need was not deduplicated: inDegree[c]=%d", g.InDegree["c"])
	}
}

func TestParseValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "empty steps",
			yaml:    "name: empty\nsteps: []\n",
			wantErr: "at least one step",
		},
		{
			name:    "missing id",
			yaml:    "steps:\n  - run: echo hi\n",
			wantErr: "id cannot be empty",
		},
		{
			name:    "duplicate id",
			yaml:    "steps:\n  - id: a\n    run: echo 1\n  - id: a\n    run: echo 2\n",
			wantErr: "duplicate step id",
		},
		{
			name:    "empty run",
			yaml:    "steps:\n  - id: a\n    run: \"  \"\n",
			wantErr: "run command cannot be empty",
		},
		{
			name:    "invalid timeout",
			yaml:    "steps:\n  - id: a\n    run: echo 1\n    timeout: -5s\n",
			wantErr: "invalid timeout",
		},
		{
			name:    "unknown dependency",
			yaml:    "steps:\n  - id: a\n    needs: [ghost]\n    run: echo 1\n",
			wantErr: "unknown step",
		},
		{
			name:    "self cycle",
			yaml:    "steps:\n  - id: a\n    needs: [a]\n    run: echo 1\n",
			wantErr: "cycle detected",
		},
		{
			name: "multi-node cycle",
			yaml: `
steps:
  - id: a
    needs: [c]
    run: echo a
  - id: b
    needs: [a]
    run: echo b
  - id: c
    needs: [b]
    run: echo c
`,
			wantErr: "cycle detected",
		},
		{
			name:    "unknown yaml field rejected",
			yaml:    "steps:\n  - id: a\n    run: echo 1\n    bogus: true\n",
			wantErr: "field bogus not found",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got error %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}
