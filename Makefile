.PHONY: build install test

build:
	mkdir -p bin
	go build -o ./bin/deepai-bot ./cmd/deepai-bot

install: build
	mkdir -p ~/.local/bin
	install -m 755 ./bin/deepai-bot ~/.local/bin/deepai-bot

test:
	go test ./...
