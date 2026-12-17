package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/engine"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/store"
)

func main() {
	dsn := flag.String("database-url", "", "PostgreSQL URL")
	interval := flag.Duration("interval", 100*time.Millisecond, "reconciliation interval")
	flag.Parse()
	if *dsn == "" {
		log.Fatal("-database-url is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	s, err := store.NewPostgres(ctx, *dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer s.Close()
	if err := s.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	log.Printf("scheduler started")
	if err := engine.New(s).RunScheduler(ctx, *interval); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
