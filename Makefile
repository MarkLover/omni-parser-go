.PHONY: build run-worker run-master compose-up compose-down force-clean proto tidy

# Paths and Vars
BIN_DIR = bin
PROTO_DIR = api/proto/v1

all: compose-up proto tidy build

# Infrastructure Generation 
compose-up:
	docker-compose up -d

compose-down:
	docker-compose down

force-clean:
	docker-compose down -v

# Code Generation & Formatting
proto:
	protoc --go_out=. --go_opt=paths=source_relative \
	--go-grpc_out=. --go-grpc_opt=paths=source_relative \
	$(PROTO_DIR)/worker.proto

tidy:
	go mod tidy
	go fmt ./...

# Build targets
build: build-worker build-master

build-worker:
	go build -o $(BIN_DIR)/worker ./cmd/worker

build-master:
	go build -o $(BIN_DIR)/master ./cmd/master

# Execution targets
run-worker:
	go run ./cmd/worker/main.go

run-master:
	go run ./cmd/master/main.go
