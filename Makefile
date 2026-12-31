.PHONY: build test vet proto run-self pg-up pg-down

build:
	go build -o lucid ./cmd/lucid

vet:
	go vet ./...

test:
	go test -race -v ./...

proto:
	protoc -I proto \
		--go_out=. --go_opt=module=github.com/iabasraza/lucid \
		--go-grpc_out=. --go-grpc_opt=module=github.com/iabasraza/lucid \
		proto/lucid/v1/worker.proto

run-self:
	go run ./cmd/lucid run -f lucid.yaml

pg-up:
	docker compose up -d postgres

pg-down:
	docker compose down
