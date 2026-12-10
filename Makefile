.PHONY: generate migrate migrate-down run lint test test-integration

# Переменные из .env, его создаёт tripgoctl
-include .env
export

# Пакеты, по которым считаем обязательное покрытие (не ниже 50%)
CORE_PKGS_RE := /internal/(domain|usecase)/
# Пакеты с интеграционными тестами (тег integration, нужен Docker)
INTEGRATION_PKGS := ./internal/repository/... ./internal/infra/kafka/... ./internal/e2e/...

# gRPC: исходные proto, каталог результата и пути Go-пакетов (флаг M).
# push.proto из contracts/ не правим, поэтому его go_package задаём через M
PROTO_DIR := contracts/proto
PROTO_OUT := internal/generated
PROTO_GO_MODULE := github.com/ShtyroffI/tripgo-lab/internal/generated
PROTO_FILES := trip/v1/trip_service.proto push/v1/push.proto
PROTO_PUSH_M := Mpush/v1/push.proto=$(PROTO_GO_MODULE)/push/v1;pushv1

# Вся кодогенерация: OpenAPI, gRPC из proto и моки (go:generate рядом с contract.go).
# Плагины protoc берём из go tool (без глобальных бинарей), нужен только protoc.
# Результат коммитим, руками не правим
generate:
	go tool oapi-codegen \
		-generate types,chi-server \
		-package api \
		-o api/api.gen.go \
		-include-tags Trips,Positions,Service \
		contracts/openapi/trip-service.openapi.yaml
	mkdir -p $(PROTO_OUT)
	protoc \
		--plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" \
		--plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" \
		-I $(PROTO_DIR) \
		--go_out=$(PROTO_OUT) --go_opt=paths=source_relative \
		--go_opt='$(PROTO_PUSH_M)' \
		--go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative \
		--go-grpc_opt='$(PROTO_PUSH_M)' \
		$(PROTO_FILES)
	go generate ./...

migrate:
	go tool goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down:
	go tool goose -dir migrations postgres "$$DATABASE_URL" down-to 0

run:
	go run ./cmd/trip-service

lint:
	golangci-lint run ./...

# Только unit-тесты (без Docker и PostgreSQL; интеграционные — make test-integration).
# В конце печатаем общее покрытие и покрытие domain + usecase
test:
	go test -race -coverprofile=coverage.out ./...
	@echo "Покрытие, всего:"
	@go tool cover -func=coverage.out | tail -1
	@grep -E '^mode:|$(CORE_PKGS_RE)' coverage.out > coverage.core.out
	@echo "Покрытие, domain + usecase:"
	@go tool cover -func=coverage.core.out | tail -1

# Только интеграционные тесты: репозиторий (PostgreSQL), kafka (Redpanda) и сквозной e2e
test-integration:
	go test -race -tags integration $(INTEGRATION_PKGS)
