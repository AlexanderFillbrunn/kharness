// Command api serves the REST + SSE API of the harness: agents, sessions,
// messages, the log, and the token stream. The event log lives in Postgres
// (pginfra); the work queue, leases and cancellation hub stay in Redis
// (redisinfra); streamed tokens move over Redis Pub/Sub, and every persisted
// batch publishes an event hint on "kharness:events:{session}" so SSE streams
// wake on commit instead of polling.
//
// Environment:
//
//	ADDR          listen address (default :8080)
//	DATABASE_URL  Postgres DSN, required unless KHARNESS_STORE=mem
//	REDIS_URL     Redis DSN for the work queue, cancels, token broker and
//	              event hints; required — the api process only enqueues work,
//	              a worker process consumes it, and without a queue no arc
//	              is ever run
//	API_TOKEN     bearer token callers must present; empty disables auth
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"

	"github.com/redis/go-redis/v9"

	"fillbrunn.ai/kube-agent/api/pkg/api"
	"fillbrunn.ai/kube-agent/pginfra/pkg/pginfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/redisinfra/pkg/redisinfra"
)

func main() {
	ctx := context.Background()
	logger := slog.Default()

	addr := env("ADDR", ":8080")
	token := os.Getenv("API_TOKEN")
	dsn := os.Getenv("DATABASE_URL")
	redisURL := os.Getenv("REDIS_URL")

	var persistor common.EventPersistor
	var source common.EventSource
	var catalog api.Catalog
	var broker common.TokenBroker
	var hints common.EventHintBroker
	var enqueuer common.WorkEnqueuer
	var cancels api.CancelNotifier

	if dsn == "" && os.Getenv("KHARNESS_STORE") != "mem" {
		logger.Error("DATABASE_URL is required (or set KHARNESS_STORE=mem for the in-memory store)")
		os.Exit(1)
	}
	if redisURL == "" {
		logger.Error("REDIS_URL is required: this process enqueues work for a worker process to consume, and without a queue no arc is ever run")
		os.Exit(1)
	}
	if dsn != "" {
		store, err := pginfra.New(ctx, dsn)
		if err != nil {
			logger.Error("open postgres", "error", err)
			os.Exit(1)
		}
		defer func() { _ = store.Close() }()
		persistor, source = store, store
		cat, err := api.NewPGCatalog(ctx, store.DB())
		if err != nil {
			logger.Error("catalog schema", "error", err)
			os.Exit(1)
		}
		catalog = cat
	} else {
		mem := common.NewMemStore()
		persistor, source = mem, mem
		catalog = api.NewMemCatalog()
	}

	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		logger.Error("parse REDIS_URL", "error", err)
		os.Exit(1)
	}
	client := redis.NewClient(opt)
	queue, err := redisinfra.NewRedisWorkQueue(client)
	if err != nil {
		logger.Error("work queue", "error", err)
		os.Exit(1)
	}
	enqueuer = queue
	cancels = redisinfra.NewRedisCancels(client)
	broker = redisinfra.NewRedisTokenBroker(client)
	hints = redisinfra.NewRedisEventHints(client)

	// Every write announces itself on the hint bus, so the stream endpoint
	// wakes on commit instead of polling the log.
	persistor = common.PublishEvents(persistor, common.HintSink(hints))

	srv := &api.Server{
		Persistor: persistor, Source: source, Enqueuer: enqueuer,
		Cancels: cancels, Broker: broker, Hints: hints, Catalog: catalog,
		Token: token, Logger: logger,
	}
	logger.Info("api listening", "addr", addr)
	if err := http.ListenAndServe(addr, srv.Handler()); err != nil {
		logger.Error("serve", "error", err)
		os.Exit(1)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
