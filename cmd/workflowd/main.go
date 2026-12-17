package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/api"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/engine"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/store"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dsn := flag.String("database-url", "", "PostgreSQL URL; required unless -store=memory")
	kind := flag.String("store", "postgres", "postgres or memory")
	token := flag.String("api-token", os.Getenv("WORKFLOW_API_TOKEN"), "Bearer token; required for the network API")
	flag.Parse()
	if *token == "" {
		log.Fatal("-api-token or WORKFLOW_API_TOKEN is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var s store.Store
	var err error
	if *kind == "memory" {
		s = store.NewMemory()
	} else {
		if *dsn == "" {
			log.Fatal("-database-url is required for the default postgres store")
		}
		var p *store.PostgresStore
		p, err = store.NewPostgres(ctx, *dsn)
		if err == nil {
			err = p.Migrate(ctx)
		}
		s = p
	}
	if err != nil {
		log.Fatal(err)
	}
	defer s.Close()
	e := engine.New(s)
	srv := &http.Server{Addr: *addr, Handler: api.NewWithToken(e, *token).Handler()}
	go func() { <-ctx.Done(); _ = srv.Shutdown(context.Background()) }()
	log.Printf("workflowd listening on %s using %s store", *addr, *kind)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
