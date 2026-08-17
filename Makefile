.PHONY: test run tidy

tidy:
	go mod tidy

test:
	go test ./...

run:
	USE_INMEMORY_MQ=true go run ./cmd/server
