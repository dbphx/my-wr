export TEST_DATABASE_URL ?= postgres://postgres:test@127.0.0.1:55432/wr?sslmode=disable
export TEST_REDIS_A ?= 127.0.0.1:56379
export TEST_REDIS_B ?= 127.0.0.1:56380
export TEST_REDIS_C ?= 127.0.0.1:56381
export TEST_REDIS_D ?= 127.0.0.1:56382
export TEST_KAFKA ?= 127.0.0.1:59092

.PHONY: test test-up test-down vet
test: test-up vet
	go test -race -count=1 -p 3 ./... # timing tests need some idle CPU
test-up:
	docker compose -f compose.test.yml up -d --wait
test-down:
	docker compose -f compose.test.yml down -v
vet:
	go vet ./...

.PHONY: up down load chaos
up:
	./scripts/dev-env.sh
	docker compose up -d --build --wait nginx controller-1 controller-2 sentinel-1 sentinel-2 sentinel-3
	docker compose run --rm events
down:
	docker compose down
load:
	set -a; . ./.env; set +a; go run ./cmd/wrload -users 100000 -capacity 10000 -rate 5000 -status 10s
chaos:
	./scripts/chaos.sh

.PHONY: worker worker-test chaos-worker
worker:
	./scripts/worker.sh
worker-test:
	cd worker && npm ci && npm test
chaos-worker:
	WRLOAD_ARGS="-url http://127.0.0.1:8787 -admin-url http://127.0.0.1:8088" ./scripts/chaos.sh

.PHONY: compare
compare:
	./scripts/compare.sh

.PHONY: apply demo
# Run after editing events.yml; nothing needs a restart.
apply:
	docker compose run --rm events
demo: apply
	set -a; . ./.env; set +a; go run ./cmd/wrdemo -file "$${EVENTS:-events.yml}"

.PHONY: up-kafka down-kafka chaos-kafka compare-core
up-kafka:
	./scripts/dev-env.sh
	docker compose -f compose.kafka.yml up -d --build --wait nginx sentinel-1 sentinel-2 sentinel-3
down-kafka:
	docker compose -f compose.kafka.yml down
chaos-kafka:
	./scripts/chaos-kafka.sh

.PHONY: up-redis down-redis chaos-redis restart-redis worker-redis
up-redis:
	./scripts/dev-env.sh
	docker compose -f compose.redis.yml up -d --build --wait nginx sentinel-1 sentinel-2 sentinel-3
down-redis:
	docker compose -f compose.redis.yml down
chaos-redis:
	./scripts/chaos-redis.sh
# Needs a fresh stack: checks that restarting everything keeps the elected master.
restart-redis:
	./scripts/restart-redis.sh
# The same Worker in front of the Redis-only stack.
worker-redis:
	ORIGIN=http://127.0.0.1:18091 ./scripts/worker.sh

# Runs the stacks one after the other and leaves both stopped.
compare-core:
	CHAOS=1 ./scripts/compare-core.sh

.PHONY: sales
# Several sales sharing the system limits. Needs `make up`.
sales:
	./scripts/sales.sh

.PHONY: draw
# Shows who gets tickets with and without a draw. Needs `make up`.
draw:
	./scripts/draw.sh
