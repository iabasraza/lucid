package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/iabasraza/lucid/internal/dag"
	"github.com/iabasraza/lucid/internal/runner"
)

const version = "0.1.0-m1"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "plan":
		os.Exit(cmdPlan(os.Args[2:]))
	case "run":
		os.Exit(cmdRun(os.Args[2:]))
	case "version", "-v", "--version":
		fmt.Printf("lucid %s\n", version)
	case "help", "-h", "--help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, `lucid - local & distributed DAG CI/CD runner

Usage:
  lucid plan [-f lucid.yaml]                     Validate pipeline and print parallel stages
  lucid run  [-f lucid.yaml] [-j N] [-fail-fast] Execute pipeline with live prefixed logs
  lucid version                                  Print version`)
}

func cmdPlan(args []string) int {
	fs := flag.NewFlagSet("plan", flag.ContinueOnError)
	file := fs.String("f", "lucid.yaml", "path to pipeline YAML file")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	g, err := dag.LoadFile(*file)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 1
	}

	fmt.Printf("Pipeline: %s (%d steps, %d stages)\n", g.Pipeline.Name, len(g.Steps), len(g.Waves))
	for i, wave := range g.Waves {
		fmt.Printf("  stage %d: [%s]\n", i+1, strings.Join(wave, ", "))
	}
	fmt.Println("\nDependencies:")
	for _, id := range g.Order {
		step := g.Steps[id]
		deps := "none"
		if len(step.Needs) > 0 {
			deps = strings.Join(step.Needs, ", ")
		}
		extra := ""
		if step.ParsedTimeout > 0 {
			extra = fmt.Sprintf(" (timeout: %s)", step.ParsedTimeout)
		}
		fmt.Printf("  - %s <- [%s]%s\n", id, deps, extra)
	}
	return 0
}

func cmdRun(args []string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	file := fs.String("f", "lucid.yaml", "path to pipeline YAML file")
	jobs := fs.Int("j", max(1, runtime.NumCPU()), "max parallel steps")
	failFast := fs.Bool("fail-fast", false, "cancel running steps immediately when any step fails")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	absFile, err := filepath.Abs(*file)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 1
	}
	g, err := dag.LoadFile(absFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	r := runner.New(runner.Options{
		MaxParallel: *jobs,
		WorkDir:     filepath.Dir(absFile),
		Output:      os.Stdout,
		FailFast:    *failFast,
	})

	fmt.Printf("==> Running pipeline %q (%d steps, max parallel %d)\n", g.Pipeline.Name, len(g.Steps), *jobs)
	res, err := r.Run(ctx, g)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 1
	}

	fmt.Printf("\n==> Summary for %q (total %s)\n", res.Pipeline, res.Duration.Round(time.Millisecond))
	for _, id := range res.Order {
		sr := res.Steps[id]
		fmt.Printf("  %-14s %-10s %s\n", sr.ID, sr.Status, sr.Duration.Round(time.Millisecond))
	}

	if ctx.Err() != nil {
		return 130
	}
	if !res.OK() {
		return 1
	}
	return 0
}
