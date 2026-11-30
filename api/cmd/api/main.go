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
//	REDIS_URL     Redis DSN for queue/cancels/token broker; empty uses
//	              in-memory stand-ins (single-process dev only)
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

// logEnqueuer discards work items with a log line: single-process dev mode
// without Redis has no worker to take them.
type logEnqueuer struct{ logger *slog.Logger }

func (e logEnqueuer) Enqueue(_ context.Context, ref common.ArcRef, agentID string, triggerSeq int) error {
	e.logger.Info("no queue configured, work item dropped", "session", ref.SessionID, "arc", ref.ArcID, "agent", agentID, "trigger_seq", triggerSeq)
	return nil
}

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
		logger.Error("DATABASE_URL is required (or set KHARNESS_STORE=mem for single-process dev)")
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

	if redisURL != "" {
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
	} else {
		enqueuer = logEnqueuer{logger}
		broker = common.NewMemTokenBroker()
		hints = common.NewMemEventHints()
	}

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
