package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/iabasraza/lucid/internal/api"
	"github.com/iabasraza/lucid/internal/broker"
	"github.com/iabasraza/lucid/internal/cache"
	"github.com/iabasraza/lucid/internal/dag"
	"github.com/iabasraza/lucid/internal/runner"
	"github.com/iabasraza/lucid/internal/store"
	"github.com/iabasraza/lucid/internal/web"
	"github.com/iabasraza/lucid/internal/worker"
)

const version = "1.1.0"

func main() {
	root := newRootCmd()
	if err := root.Execute(); err != nil {
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:     "lucid",
		Short:   "Local & distributed DAG CI/CD pipeline runner",
		Version: version,
	}
	root.AddCommand(
		newPlanCmd(),
		newRunCmd(),
		newCacheCmd(),
		newServerCmd(),
		newAgentCmd(),
		newUICmd(),
	)
	return root
}

func newPlanCmd() *cobra.Command {
	var file string
	cmd := &cobra.Command{
		Use:   "plan",
		Short: "Validate pipeline YAML and print parallel execution stages",
		RunE: func(cmd *cobra.Command, args []string) error {
			g, err := dag.LoadFile(file)
			if err != nil {
				return err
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
			return nil
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "lucid.yaml", "path to pipeline YAML file")
	return cmd
}

func newRunCmd() *cobra.Command {
	var (
		file     string
		jobs     int
		failFast bool
		noCache  bool
	)
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Execute a pipeline locally with parallel DAG scheduling and SHA-256 caching",
		RunE: func(cmd *cobra.Command, args []string) error {
			absFile, err := filepath.Abs(file)
			if err != nil {
				return err
			}
			g, err := dag.LoadFile(absFile)
			if err != nil {
				return err
			}

			workDir := filepath.Dir(absFile)
			var cs *cache.Store
			if !noCache {
				cs, err = cache.Open(filepath.Join(workDir, ".lucid", "cache"))
				if err != nil {
					return err
				}
			}

			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			r := runner.New(runner.Options{
				MaxParallel: jobs,
				WorkDir:     workDir,
				Output:      os.Stdout,
				FailFast:    failFast,
				Cache:       cs,
				NoCache:     noCache,
			})

			fmt.Printf("==> Running pipeline %q (%d steps, max parallel %d)\n", g.Pipeline.Name, len(g.Steps), jobs)
			res, err := r.Run(ctx, g)
			if err != nil {
				return err
			}

			fmt.Printf("\n==> Summary for %q (total %s)\n", res.Pipeline, res.Duration.Round(time.Millisecond))
			for _, id := range res.Order {
				sr := res.Steps[id]
				fmt.Printf("  %-14s %-10s %s\n", sr.ID, sr.Status, sr.Duration.Round(time.Millisecond))
			}

			if ctx.Err() != nil {
				os.Exit(130)
			}
			if !res.OK() {
				return errors.New("pipeline failed")
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "lucid.yaml", "path to pipeline YAML file")
	cmd.Flags().IntVarP(&jobs, "jobs", "j", max(1, runtime.NumCPU()), "max parallel steps")
	cmd.Flags().BoolVar(&failFast, "fail-fast", false, "cancel running steps immediately when any step fails")
	cmd.Flags().BoolVar(&noCache, "no-cache", false, "disable SHA-256 step caching for this run")
	return cmd
}

func newCacheCmd() *cobra.Command {
	var dir string
	cacheCmd := &cobra.Command{
		Use:   "cache",
		Short: "Inspect or clear the local SHA-256 artifact cache",
	}
	cacheCmd.PersistentFlags().StringVar(&dir, "dir", ".", "pipeline root directory containing .lucid/cache")

	lsCmd := &cobra.Command{
		Use:   "ls",
		Short: "List cached step entries and unique blob size",
		RunE: func(cmd *cobra.Command, args []string) error {
			absDir, err := filepath.Abs(dir)
			if err != nil {
				return err
			}
			cs, err := cache.Open(filepath.Join(absDir, ".lucid", "cache"))
			if err != nil {
				return err
			}
			sum, err := cs.List()
			if err != nil {
				return err
			}
			fmt.Printf("Cache: %d entries, %d unique blobs, %d bytes\n", sum.Entries, sum.UniqueBlobs, sum.TotalBytes)
			for _, item := range sum.Items {
				fmt.Printf("  %s  %-12s  %d file(s)  %s\n",
					item.Key[:12], item.StepID, len(item.Files), item.CreatedAt.Format(time.RFC3339))
			}
			return nil
		},
	}

	cleanCmd := &cobra.Command{
		Use:   "clean",
		Short: "Remove all cached entries and blobs",
		RunE: func(cmd *cobra.Command, args []string) error {
			absDir, err := filepath.Abs(dir)
			if err != nil {
				return err
			}
			cs, err := cache.Open(filepath.Join(absDir, ".lucid", "cache"))
			if err != nil {
				return err
			}
			if err := cs.Clean(); err != nil {
				return err
			}
			fmt.Println("cache cleared")
			return nil
		},
	}

	cacheCmd.AddCommand(lsCmd, cleanCmd)
	return cacheCmd
}

func newServerCmd() *cobra.Command {
	var (
		addr          string
		debugAddr     string
		dsn           string
		pipeline      string
		webhookSecret string
		leaseTTL      time.Duration
		maxAttempts   int
	)
	cmd := &cobra.Command{
		Use:   "server",
		Short: "Run the Gin coordinator API, webhooks, and optional PostgreSQL store",
		RunE: func(cmd *cobra.Command, args []string) error {
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			var persist broker.Persistence
			if dsn != "" {
				pg, err := store.OpenPostgres(ctx, dsn)
				if err != nil {
					return err
				}
				defer pg.Close()
				persist = pg
				logger.Info("connected to PostgreSQL store")
			}

			b := broker.New(broker.Options{
				LeaseTTL:    leaseTTL,
				MaxAttempts: maxAttempts,
				Store:       persist,
			})
			if persist != nil {
				n, err := b.Recover(ctx)
				if err != nil {
					return fmt.Errorf("recover runs: %w", err)
				}
				logger.Info("recovered persisted runs", "count", n)
			}

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				b.RunLeaseReaper(ctx, time.Second)
			}()

			srv := &http.Server{
				Addr: addr,
				Handler: api.NewHandler(api.Options{
					Broker:          b,
					Logger:          logger,
					WebhookSecret:   webhookSecret,
					DefaultPipeline: pipeline,
				}),
				ReadHeaderTimeout: 5 * time.Second,
				IdleTimeout:       60 * time.Second,
			}

			if debugAddr != "" {
				dbg := &http.Server{Addr: debugAddr, Handler: http.DefaultServeMux}
				go func() {
					logger.Info("pprof listening", "addr", debugAddr)
					if err := dbg.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
						logger.Warn("pprof server error", "err", err)
					}
				}()
				defer func() {
					sdCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					_ = dbg.Shutdown(sdCtx)
				}()
			}

			go func() {
				<-ctx.Done()
				sdCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = srv.Shutdown(sdCtx)
			}()

			logger.Info("lucid Gin coordinator listening",
				"addr", addr,
				"postgres", dsn != "",
				"lease_ttl", leaseTTL,
				"max_attempts", maxAttempts,
			)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return err
			}

			stop()
			wg.Wait()
			logger.Info("lucid coordinator shut down cleanly")
			return nil
		},
	}

	cmd.Flags().StringVar(&addr, "addr", "127.0.0.1:8090", "HTTP listen address")
	cmd.Flags().StringVar(&debugAddr, "debug-addr", "127.0.0.1:6061", "pprof listen address (empty to disable)")
	cmd.Flags().StringVar(&dsn, "dsn", os.Getenv("DATABASE_URL"), "PostgreSQL DSN (empty = in-memory)")
	cmd.Flags().StringVar(&pipeline, "pipeline", "lucid.yaml", "default pipeline YAML triggered by webhooks")
	cmd.Flags().StringVar(&webhookSecret, "webhook-secret", os.Getenv("LUCID_WEBHOOK_SECRET"), "HMAC-SHA256 secret for /webhooks/github")
	cmd.Flags().DurationVar(&leaseTTL, "lease-ttl", broker.DefaultLeaseTTL, "worker job lease TTL")
	cmd.Flags().IntVar(&maxAttempts, "max-attempts", broker.DefaultMaxAttempts, "max attempts per job before failing")
	return cmd
}

func newAgentCmd() *cobra.Command {
	var (
		serverURL string
		workerID  string
		dir       string
		poll      time.Duration
		heartbeat time.Duration
	)
	cmd := &cobra.Command{
		Use:   "agent",
		Short: "Run a worker agent that claims leased jobs and streams logs",
		RunE: func(cmd *cobra.Command, args []string) error {
			absDir, err := filepath.Abs(dir)
			if err != nil {
				return err
			}
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			agent := worker.New(worker.Options{
				ServerURL:         serverURL,
				WorkerID:          workerID,
				WorkDir:           absDir,
				PollInterval:      poll,
				HeartbeatInterval: heartbeat,
				Logger:            logger,
			})
			return agent.Run(ctx)
		},
	}
	cmd.Flags().StringVar(&serverURL, "server", "http://127.0.0.1:8090", "coordinator HTTP base URL")
	cmd.Flags().StringVar(&workerID, "id", "", "worker identifier (default: hostname-pid)")
	cmd.Flags().StringVar(&dir, "dir", ".", "working directory for executing jobs")
	cmd.Flags().DurationVar(&poll, "poll", 250*time.Millisecond, "poll interval when queue is empty")
	cmd.Flags().DurationVar(&heartbeat, "heartbeat", 3*time.Second, "lease heartbeat interval")
	return cmd
}

func newUICmd() *cobra.Command {
	var (
		addr   string
		apiURL string
	)
	cmd := &cobra.Command{
		Use:   "ui",
		Short: "Run the Echo live DAG web dashboard",
		RunE: func(cmd *cobra.Command, args []string) error {
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			handler, err := web.NewHandler(web.Options{APIURL: apiURL, Logger: logger})
			if err != nil {
				return err
			}
			srv := &http.Server{
				Addr:              addr,
				Handler:           handler,
				ReadHeaderTimeout: 5 * time.Second,
				IdleTimeout:       60 * time.Second,
			}

			go func() {
				<-ctx.Done()
				sdCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = srv.Shutdown(sdCtx)
			}()

			logger.Info("lucid Echo web dashboard listening", "addr", addr, "api", apiURL)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			logger.Info("lucid web dashboard shut down cleanly")
			return nil
		},
	}
	cmd.Flags().StringVar(&addr, "addr", "127.0.0.1:3000", "web UI listen address")
	cmd.Flags().StringVar(&apiURL, "api", "http://127.0.0.1:8090", "Gin coordinator API base URL")
	return cmd
}
