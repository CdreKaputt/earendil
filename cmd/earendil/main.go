package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"github.com/CdreKaputt/earendil/internal/cfqueue"
	"github.com/CdreKaputt/earendil/internal/config"
	"github.com/CdreKaputt/earendil/internal/consumer"
	"github.com/CdreKaputt/earendil/internal/devqueue"
	"github.com/CdreKaputt/earendil/internal/ingest"
	"github.com/CdreKaputt/earendil/internal/notify"
)

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "earendil: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Create db connection pool to pass to goroutines
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("creating database pool: %w", err)
	}
	defer pool.Close()

	// Use Ping to test db connection at startup.
	// Fail fast if connection invalid
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		return fmt.Errorf("connecting to database: %w", err)
	}

	sender, err := notify.NewSMTPSender(cfg.SMTP)
	if err != nil {
		return fmt.Errorf("creating SMTP sender: %w", err)
	}

	cons := consumer.New(newQueue(cfg.Queue), ingest.New(pool, logger), logger)
	notifier := notify.New(pool, sender, logger)

	logger.Info("earendil starting", "config", cfg)

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return cons.Run(ctx) })
	g.Go(func() error { return notifier.Run(ctx) })
	if err := g.Wait(); err != nil {
		return err
	}

	logger.Info("shutting down")
	return nil
}

// newQueue returns the queue cfg selects. The dev queue starts with one
// sample submission for the seeded dev-site.
func newQueue(cfg config.Queue) consumer.Queue {
	if cfg.Kind == config.QueueCloudflare {
		return cfqueue.New(cfg.AccountID, cfg.QueueID, cfg.Token)
	}
	queue := devqueue.New()
	queue.Push(devqueue.SampleBody("dev-site"))
	return queue
}
