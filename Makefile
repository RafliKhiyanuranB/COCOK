.PHONY: test race vet lint proto build build-all bench

BINARY := cocok
PLATFORMS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64

test:
	go test -v ./...

race:
	CGO_ENABLED=1 go test -race ./...

vet:
	go vet ./...

proto:
	buf lint
	buf generate

build:
	CGO_ENABLED=0 go build -o bin/$(BINARY) ./cmd/cocok

build-all:
	@mkdir -p dist
	@for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; \
		ext=""; if [ "$$os" = "windows" ]; then ext=".exe"; fi; \
		echo "Building $$os/$$arch..."; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build -o dist/$(BINARY)-$$os-$$arch$$ext ./cmd/cocok || exit 1; \
	done

bench:
	CGO_ENABLED=0 go run ./cmd/cocok bench
