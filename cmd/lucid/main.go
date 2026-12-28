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

	"github.com/iabasraza/lucid/internal/cache"
	"github.com/iabasraza/lucid/internal/dag"
	"github.com/iabasraza/lucid/internal/runner"
)

const version = "0.2.0-m2"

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
	case "cache":
		os.Exit(cmdCache(os.Args[2:]))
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
  lucid plan  [-f lucid.yaml]                               Validate pipeline and print parallel stages
  lucid run   [-f lucid.yaml] [-j N] [-fail-fast] [-no-cache] Execute pipeline with live logs & caching
  lucid cache <ls|clean> [-dir .]                           Inspect or clear the SHA-256 artifact cache
  lucid version                                             Print version`)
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
		var extras []string
		if step.ParsedTimeout > 0 {
			extras = append(extras, "timeout: "+step.ParsedTimeout.String())
		}
		if len(step.Inputs) > 0 || len(step.Outputs) > 0 {
			extras = append(extras, fmt.Sprintf("cache: %d in / %d out", len(step.Inputs), len(step.Outputs)))
		}
		extra := ""
		if len(extras) > 0 {
			extra = " (" + strings.Join(extras, ", ") + ")"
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
	noCache := fs.Bool("no-cache", false, "disable SHA-256 step caching for this run")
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

	workDir := filepath.Dir(absFile)
	var cs *cache.Store
	if !*noCache {
		cs, err = cache.Open(filepath.Join(workDir, ".lucid", "cache"))
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			return 1
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	r := runner.New(runner.Options{
		MaxParallel: *jobs,
		WorkDir:     workDir,
		Output:      os.Stdout,
		FailFast:    *failFast,
		Cache:       cs,
		NoCache:     *noCache,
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

func cmdCache(args []string) int {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: lucid cache <ls|clean> [-dir .]")
		return 2
	}
	sub := args[0]
	fs := flag.NewFlagSet("cache "+sub, flag.ContinueOnError)
	dir := fs.String("dir", ".", "pipeline root directory containing .lucid/cache")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}

	absDir, err := filepath.Abs(*dir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 1
	}
	cs, err := cache.Open(filepath.Join(absDir, ".lucid", "cache"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 1
	}

	switch sub {
	case "ls":
		sum, err := cs.List()
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			return 1
		}
		fmt.Printf("Cache: %d entries, %d unique blobs, %d bytes\n", sum.Entries, sum.UniqueBlobs, sum.TotalBytes)
		for _, item := range sum.Items {
			fmt.Printf("  %s  %-12s  %d file(s)  %s\n",
				item.Key[:12], item.StepID, len(item.Files), item.CreatedAt.Format(time.RFC3339))
		}
		return 0
	case "clean":
		if err := cs.Clean(); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			return 1
		}
		fmt.Println("cache cleared")
		return 0
	default:
		fmt.Fprintf(os.Stderr, "unknown cache subcommand %q (want ls or clean)\n", sub)
		return 2
	}
}
