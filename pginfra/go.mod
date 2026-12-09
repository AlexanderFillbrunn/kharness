module fillbrunn.ai/kube-agent/pginfra

go 1.27.1

replace fillbrunn.ai/kube-agent/proto => ../proto

replace fillbrunn.ai/kube-agent/inmeminfra => ../inmeminfra

require (
	fillbrunn.ai/kube-agent/proto v0.0.0-00010101000000-000000000000
	github.com/jackc/pgx/v5 v5.13.0
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)
