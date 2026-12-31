.PHONY: build test vet run-self pg-up pg-down

build:
	go build -o lucid ./cmd/lucid

vet:
	go vet ./...

test:
	go test -race -v ./...

run-self:
	go run ./cmd/lucid run -f lucid.yaml

pg-up:
	docker compose up -d postgres

pg-down:
	docker compose down
