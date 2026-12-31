// Package dag parses, validates, and topologically sorts CI pipeline definitions.
package dag

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Pipeline defines a named collection of steps and their dependencies.
type Pipeline struct {
	Name  string            `yaml:"name"`
	Env   map[string]string `yaml:"env,omitempty"`
	Steps []Step            `yaml:"steps"`
}

// Step represents one shell command inside a Pipeline DAG.
type Step struct {
	ID      string            `yaml:"id"`
	Name    string            `yaml:"name,omitempty"`
	Run     string            `yaml:"run"`
	Dir     string            `yaml:"dir,omitempty"`
	Image   string            `yaml:"image,omitempty"`
	CPUs    string            `yaml:"cpus,omitempty"`
	Memory  string            `yaml:"memory,omitempty"`
	Needs   []string          `yaml:"needs,omitempty"`
	Env     map[string]string `yaml:"env,omitempty"`
	Timeout string            `yaml:"timeout,omitempty"`
	Inputs  []string          `yaml:"inputs,omitempty"`
	Outputs []string          `yaml:"outputs,omitempty"`

	// ParsedTimeout is populated during Validate (zero means no step timeout).
	ParsedTimeout time.Duration `yaml:"-"`
}

// DisplayName returns Name when set, falling back to ID.
func (s Step) DisplayName() string {
	if s.Name != "" {
		return s.Name
	}
	return s.ID
}

// Graph is a validated, topologically ordered pipeline DAG.
type Graph struct {
	Pipeline   *Pipeline
	Steps      map[string]Step
	Dependents map[string][]string // stepID -> steps that directly depend on it
	InDegree   map[string]int      // stepID -> count of direct dependencies
	Waves      [][]string          // topological levels (steps in the same wave have no deps on each other)
	Order      []string            // flat deterministic topological order
}

// LoadFile reads and validates a pipeline YAML file.
func LoadFile(path string) (*Graph, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read pipeline %q: %w", path, err)
	}
	return Parse(data)
}

// Parse decodes YAML bytes, validates all fields, and builds an execution Graph.
func Parse(data []byte) (*Graph, error) {
	var p Pipeline
	dec := yaml.NewDecoder(strings.NewReader(string(data)))
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("parse pipeline yaml: %w", err)
	}
	return Build(&p)
}

// Build validates p, checks for missing references and cycles, and computes
// topological execution waves using Kahn's algorithm.
func Build(p *Pipeline) (*Graph, error) {
	if p == nil {
		return nil, errors.New("pipeline cannot be nil")
	}
	if len(p.Steps) == 0 {
		return nil, errors.New("pipeline must contain at least one step")
	}
	if strings.TrimSpace(p.Name) == "" {
		p.Name = "unnamed"
	}

	steps := make(map[string]Step, len(p.Steps))
	inDegree := make(map[string]int, len(p.Steps))
	dependents := make(map[string][]string, len(p.Steps))

	for i := range p.Steps {
		s := p.Steps[i]
		if strings.TrimSpace(s.ID) == "" {
			return nil, fmt.Errorf("step[%d]: id cannot be empty", i)
		}
		if _, dup := steps[s.ID]; dup {
			return nil, fmt.Errorf("duplicate step id %q", s.ID)
		}
		if strings.TrimSpace(s.Run) == "" {
			return nil, fmt.Errorf("step %q: run command cannot be empty", s.ID)
		}
		if s.Timeout != "" {
			d, err := time.ParseDuration(s.Timeout)
			if err != nil || d <= 0 {
				return nil, fmt.Errorf("step %q: invalid timeout %q (want positive duration like 30s or 2m)", s.ID, s.Timeout)
			}
			s.ParsedTimeout = d
		}
		if s.CPUs != "" {
			v, err := strconv.ParseFloat(s.CPUs, 64)
			if err != nil || v <= 0 {
				return nil, fmt.Errorf("step %q: invalid cpus %q (want positive number like 0.5 or 2)", s.ID, s.CPUs)
			}
		}
		if s.Memory != "" {
			if !validMemoryLimit(s.Memory) {
				return nil, fmt.Errorf("step %q: invalid memory %q (want positive size like 256m or 1g)", s.ID, s.Memory)
			}
		}
		if (s.CPUs != "" || s.Memory != "") && strings.TrimSpace(s.Image) == "" {
			return nil, fmt.Errorf("step %q: cpus/memory limits require an image", s.ID)
		}
		// Deduplicate Needs while preserving deterministic order.
		if len(s.Needs) > 1 {
			seen := make(map[string]struct{}, len(s.Needs))
			dedup := make([]string, 0, len(s.Needs))
			for _, dep := range s.Needs {
				if _, ok := seen[dep]; ok {
					continue
				}
				seen[dep] = struct{}{}
				dedup = append(dedup, dep)
			}
			s.Needs = dedup
		}
		steps[s.ID] = s
		inDegree[s.ID] = 0
		p.Steps[i] = s
	}

	// Validate dependency edges and build adjacency lists.
	for _, s := range p.Steps {
		for _, dep := range s.Needs {
			if dep == s.ID {
				return nil, fmt.Errorf("cycle detected: step %q depends on itself", s.ID)
			}
			if _, ok := steps[dep]; !ok {
				return nil, fmt.Errorf("step %q depends on unknown step %q", s.ID, dep)
			}
			dependents[dep] = append(dependents[dep], s.ID)
			inDegree[s.ID]++
		}
	}
	for id := range dependents {
		slices.Sort(dependents[id])
	}

	// Kahn's algorithm grouped by level so `lucid plan` can display parallel waves.
	remaining := make(map[string]int, len(inDegree))
	var current []string
	for id, deg := range inDegree {
		remaining[id] = deg
		if deg == 0 {
			current = append(current, id)
		}
	}
	slices.Sort(current)

	var waves [][]string
	var order []string

	for len(current) > 0 {
		waves = append(waves, current)
		order = append(order, current...)

		var next []string
		for _, id := range current {
			for _, child := range dependents[id] {
				remaining[child]--
				if remaining[child] == 0 {
					next = append(next, child)
				}
			}
		}
		slices.Sort(next)
		current = next
	}

	if len(order) != len(steps) {
		var stuck []string
		for id, deg := range remaining {
			if deg > 0 {
				stuck = append(stuck, id)
			}
		}
		slices.Sort(stuck)
		return nil, fmt.Errorf("cycle detected involving steps: %s", strings.Join(stuck, ", "))
	}

	return &Graph{
		Pipeline:   p,
		Steps:      steps,
		Dependents: dependents,
		InDegree:   inDegree,
		Waves:      waves,
		Order:      order,
	}, nil
}

func validMemoryLimit(s string) bool {
	s = strings.TrimSpace(strings.ToLower(s))
	if s == "" {
		return false
	}
	last := s[len(s)-1]
	num := s
	switch last {
	case 'b', 'k', 'm', 'g':
		num = s[:len(s)-1]
	}
	if num == "" {
		return false
	}
	v, err := strconv.ParseUint(num, 10, 64)
	return err == nil && v > 0
}
