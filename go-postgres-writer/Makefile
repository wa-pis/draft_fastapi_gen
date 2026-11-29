.PHONY: build build-oapi generate test test-oapi

build:
	go build -o go-postgres-writer .

build-oapi:
	go build -tags oapi -o go-postgres-writer-oapi .

generate:
	go generate ./...

test:
	go test -race ./...

test-oapi:
	go test -race -tags oapi ./...
