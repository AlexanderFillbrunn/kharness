module fillbrunn.ai/kube-agent/api

go 1.27.1

replace fillbrunn.ai/kube-agent/proto => ../proto

replace fillbrunn.ai/kube-agent/inmeminfra => ../inmeminfra

replace fillbrunn.ai/kube-agent/catalog => ../catalog

replace (
	fillbrunn.ai/kube-agent/pginfra => ../pginfra
	fillbrunn.ai/kube-agent/redisinfra => ../redisinfra
)

require (
	fillbrunn.ai/kube-agent/catalog v0.0.0-00010101000000-000000000000
	fillbrunn.ai/kube-agent/inmeminfra v0.0.0-00010101000000-000000000000
	fillbrunn.ai/kube-agent/pginfra v0.0.0
	fillbrunn.ai/kube-agent/proto v0.0.0
	fillbrunn.ai/kube-agent/redisinfra v0.0.0
	github.com/kelseyhightower/envconfig v1.4.0
	github.com/redis/go-redis/v9 v9.23.0
)

require (
	fillbrunn.ai/kube-agent/agent v0.0.0 // indirect
	github.com/a2aproject/a2a-go v0.3.15 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/google/jsonschema-go v0.4.3 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/pgx/v5 v5.13.0 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/modelcontextprotocol/go-sdk v1.8.0 // indirect
	github.com/segmentio/asm v1.1.3 // indirect
	github.com/segmentio/encoding v0.5.4 // indirect
	github.com/yosida95/uritemplate/v3 v3.0.2 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/net v0.57.0 // indirect
	golang.org/x/oauth2 v0.35.0 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	golang.org/x/time v0.15.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20250715232539-7130f93afb79 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20250715232539-7130f93afb79 // indirect
	google.golang.org/grpc v1.73.0 // indirect
	google.golang.org/protobuf v1.36.6 // indirect
)

replace fillbrunn.ai/kube-agent/agent => ../agent
