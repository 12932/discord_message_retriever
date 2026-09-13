# Pure Go, always. CGO_ENABLED=0 is what makes the binary a single static artefact per
# platform, and `nodynamic` stops gen2brain/avif from loading a system libavif at runtime so
# encodes are reproducible across machines. Both are enforced here and in CI rather than
# left to the developer's environment.
export CGO_ENABLED := 0
GOFLAGS := -trimpath -tags=nodynamic
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

BIN := dmr
PKG := ./cmd/dmr
TARGETS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64

.PHONY: all build test lint fmt vet cross clean

all: lint test build

build:
	go build $(GOFLAGS) -ldflags '$(LDFLAGS)' -o $(BIN) $(PKG)

test:
	go test $(GOFLAGS) -race ./...

# gofmt is a hard failure, not a warning, so formatting never reaches review.
fmt:
	@unformatted="$$(gofmt -l .)"; if [ -n "$$unformatted" ]; then echo "gofmt needed:"; echo "$$unformatted"; exit 1; fi

vet:
	go vet $(GOFLAGS) ./...

lint: fmt vet
	@command -v golangci-lint >/dev/null 2>&1 && golangci-lint run ./... || echo "golangci-lint not installed; skipped"

# One binary per target under dist/, named the way goreleaser will name them.
cross:
	@for target in $(TARGETS); do \
		os=$${target%/*}; arch=$${target#*/}; ext=""; \
		[ "$$os" = windows ] && ext=.exe; \
		echo "building $$os/$$arch"; \
		GOOS=$$os GOARCH=$$arch go build $(GOFLAGS) -ldflags '$(LDFLAGS)' -o dist/$(BIN)_$${os}_$${arch}$$ext $(PKG) || exit 1; \
	done

clean:
	rm -rf $(BIN) dist/
