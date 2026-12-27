.PHONY: build install test

build:
	mkdir -p bin
	go build -o ./bin/deepai-deck ./cmd/deepai-deck

install: build
	mkdir -p ~/.local/bin
	install -m 755 ./bin/deepai-deck ~/.local/bin/deepai-deck

test:
	go test -race ./...
