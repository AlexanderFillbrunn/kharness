// Command api serves the REST + SSE API of the harness: agents, sessions,
// messages, the log, and the token stream. The event log lives in Postgres
// (pginfra); the work queue, leases and cancellation hub stay in Redis
// (redisinfra); streamed tokens move over Redis Pub/Sub, and every persisted
// batch publishes an event hint on "kharness:events:{session}" so SSE streams
// wake on commit instead of polling.
//
// Configuration comes from the environment (see Config):
//
//	ADDR            listen address (default :8080)
//	DATABASE_URL    Postgres DSN, required unless KHARNESS_STORE=mem
//	REDIS_URL       Redis DSN for the work queue, cancels, token broker and
//	                event hints; required — the api process only enqueues work,
//	                a worker process consumes it, and without a queue no arc
//	                is ever run
//	API_TOKEN       bearer token callers must present; empty disables auth
//	KHARNESS_STORE  "mem" selects the in-memory store instead of Postgres
//	KHARNESS_MIGRATE  "false" skips the catalog schema migration at startup
//	                  (default true)
//	KHARNESS_HOOKS    optional JSON map of catalog webhook event name to URL,
//	                  e.g. {"authorize":"https://hooks.example.com/auth"} —
//	                  the API is then customized purely by webhooks
package main

import (
	"context"
	"encoding/json"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"log/slog"
	"net/http"
	"os"

	"github.com/kelseyhightower/envconfig"
	"github.com/redis/go-redis/v9"

	"fillbrunn.ai/kube-agent/api/pkg/api"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/pginfra/pkg/pginfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/webhooks"
	"fillbrunn.ai/kube-agent/redisinfra/pkg/redisinfra"
)

// Config is the service configuration, resolved from environment variables by
// envconfig.
type Config struct {
	Addr        string `env:"ADDR" default:":8080" yaml:"addr"`
	DatabaseURL string `env:"DATABASE_URL" yaml:"database_url"`
	RedisURL    string `env:"REDIS_URL" required:"true" yaml:"redis_url"`
	APIToken    string `env:"API_TOKEN" yaml:"api_token"`
	Store       string `env:"KHARNESS_STORE" yaml:"store"`
	Migrate     bool   `env:"KHARNESS_MIGRATE" default:"true" yaml:"migrate"`
	Hooks       string `env:"KHARNESS_HOOKS" yaml:"hooks"`
	MediaDir    string `env:"KHARNESS_MEDIA_DIR" default:".kharnass-media" yaml:"media_dir"`
}

func main() {
	ctx := context.Background()
	logger := slog.Default()

	var cfg Config
	if err := envconfig.Process("", &cfg); err != nil {
		logger.Error("config", "error", err)
		os.Exit(1)
	}

	var persistor common.EventPersistor
	var source common.EventSource
	var agents catalog.AgentStore
	var sessions catalog.SessionStore
	var broker common.TokenBroker
	var hints common.EventHintBroker
	var enqueuer common.WorkEnqueuer
	var cancels api.CancelNotifier

	if cfg.DatabaseURL == "" && cfg.Store != "mem" {
		logger.Error("DATABASE_URL is required (or set KHARNESS_STORE=mem for the in-memory store)")
		os.Exit(1)
	}
	if cfg.DatabaseURL != "" {
		// The process owns the connection and hands it to every component
		// that needs the database: the event log, the catalog.
		db, err := pginfra.Open(cfg.DatabaseURL)
		if err != nil {
			logger.Error("open postgres", "error", err)
			os.Exit(1)
		}
		defer func() { _ = db.Close() }()
		store, err := pginfra.NewFromDB(ctx, db)
		if err != nil {
			logger.Error("apply event log schema", "error", err)
			os.Exit(1)
		}
		persistor, source = store, store
		if cfg.Migrate {
			if err := pginfra.MigrateCatalog(ctx, db); err != nil {
				logger.Error("catalog schema", "error", err)
				os.Exit(1)
			}
		}
		cat := pginfra.NewCatalog(db)
		agents = cat.Agents
		sessions = cat.Sessions
	} else {
		mem := inmeminfra.NewMemStore()
		persistor, source = mem, mem
		agents = catalog.NewMemAgentStore()
		sessions = catalog.NewMemSessionStore()
	}

	opt, err := redis.ParseURL(cfg.RedisURL)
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

	var hooks catalog.Hooks
	if cfg.Hooks != "" {
		var urls map[string]string
		if err := json.Unmarshal([]byte(cfg.Hooks), &urls); err != nil {
			logger.Error("parse KHARNESS_HOOKS", "error", err)
			os.Exit(1)
		}
		ev := map[webhooks.Event]string{}
		for k, v := range urls {
			ev[webhooks.Event(k)] = v
		}
		wh, err := catalog.NewWebhooks(ev, nil, false)
		if err != nil {
			logger.Error("catalog webhooks", "error", err)
			os.Exit(1)
		}
		defer func() { _ = wh.Close(context.Background()) }()
		hooks = wh.Hooks()
	}

	mediaProvider, err := common.NewFileMediaStoreProvider(cfg.MediaDir)
	if err != nil {
		logger.Error("media store", "error", err)
		os.Exit(1)
	}
	srv := &api.Server{
		Persistor: persistor, Source: source, Enqueuer: enqueuer,
		Cancels: cancels, Broker: broker, Hints: hints,
		Agents: agents, Sessions: sessions, Media: mediaProvider,
		Token: cfg.APIToken, Hooks: hooks, Logger: logger,
	}
	logger.Info("api listening", "addr", cfg.Addr)
	if err := http.ListenAndServe(cfg.Addr, srv.Handler()); err != nil {
		logger.Error("serve", "error", err)
		os.Exit(1)
	}
}
