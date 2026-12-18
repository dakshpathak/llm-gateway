.PHONY: build test run mock bench
build:
	go build -o bin/ ./cmd/...
test:
	go vet ./... && go test -race -cover ./...
run: build
	./bin/gateway -config config.example.json
mock: build
	./bin/mockllm -addr :9001 -delay 50ms
bench: build
	./bin/loadtest -n 4000 -c 50
