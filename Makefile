DATABASE_URL ?= postgres://earendil:earendil@localhost:5432/earendil?sslmode=disable
export DATABASE_URL

SMTP_HOST 	?= localhost
SMTP_PORT 	?= 1025
SMTP_FROM 	?= Earendil <noreply@example.com>
SMTP_TLS 	?= none
MAILPIT_URL ?= http://localhost:8025
export SMTP_HOST SMTP_PORT SMTP_FROM SMTP_TLS MAILPIT_URL

export GOOSE_DRIVER 	   := postgres
export GOOSE_DBSTRING 	   := $(DATABASE_URL)
export GOOSE_MIGRATION_DIR := migrations

.PHONY: db-up db-down db-reset db-psql migrate-up migrate-down migrate-status migrate-new sqlc sqlc-check seed test vet vuln run run-cloudflare publish

db-up:
	docker compose up -d --wait

db-down:
	docker compose down

db-reset:
	docker compose down -v
	docker compose up -d --wait

db-psql:
	docker compose exec db psql -U earendil -d earendil

migrate-up:
	go tool goose up

migrate-down:
	go tool goose down

migrate-status:
	go tool goose status

migrate-new:
	@test -n "$(name)" || (echo "usage: make migrate-new name=add_something" && exit 1)
	go tool goose -s create $(name) sql

sqlc:
	go tool sqlc generate

sqlc-check:
	go tool sqlc diff

seed:
	docker compose exec -T db psql -v ON_ERROR_STOP=1 -U earendil -d earendil < dev/seed.sql

test:
	go test -race ./...

vet:
	go vet ./...

vuln:
	go tool govulncheck ./...

run:
	go run ./cmd/earendil

# run against real Cloudflare services using the settings in .env. The
# Mailpit defaults above are cleared first so they can't leak in.
run-cloudflare:
	@test -f .env || (echo "missing .env: copy .env.example to .env and fill it in" && exit 1)
	unset SMTP_HOST SMTP_PORT SMTP_FROM SMTP_TLS && set -a && . ./.env && set +a && go run ./cmd/earendil

# put one sample submission on the Cloudflare queue in .env, for site
# dev-site unless given: make publish site=other-site
site ?= dev-site
publish:
	@test -f .env || (echo "missing .env: copy .env.example to .env and fill it in" && exit 1)
	set -a && . ./.env && set +a && go run ./cmd/publish -site $(site)
