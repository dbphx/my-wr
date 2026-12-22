export TEST_DATABASE_URL ?= postgres://postgres:test@127.0.0.1:55432/wr?sslmode=disable
export TEST_REDIS_A ?= 127.0.0.1:56379
export TEST_REDIS_B ?= 127.0.0.1:56380
export TEST_REDIS_C ?= 127.0.0.1:56381

.PHONY: test test-up test-down vet
test: test-up vet
	go test -race -count=1 ./...
test-up:
	docker compose -f compose.test.yml up -d --wait
test-down:
	docker compose -f compose.test.yml down -v
vet:
	go vet ./...
