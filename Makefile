.PHONY: test vet build build-linux build-windows build-darwin build-all tidy

GO_IMAGE := golang:1.26-bookworm
VERSION  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT   ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
LDFLAGS  := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT)

# Uses local `go` when available, otherwise falls back to Docker golang:1.26-bookworm.
HAS_GO := $(shell command -v go 2>/dev/null)
ifeq ($(HAS_GO),)
  RUN_GO = docker run --rm -v "$$PWD":/src -w /src -e CGO_ENABLED=0 $(GO_IMAGE) go
  RUN_GO_CROSS = docker run --rm -v "$$PWD":/src -w /src -e CGO_ENABLED=0 -e GOOS=$(1) -e GOARCH=$(2) $(GO_IMAGE) go
else
  RUN_GO = CGO_ENABLED=0 go
  RUN_GO_CROSS = CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) go
endif

tidy:
	$(RUN_GO) mod tidy

vet:
	$(RUN_GO) vet ./...

test:
	$(RUN_GO) test -v ./...

build:
	mkdir -p dist
	$(RUN_GO) build -trimpath -ldflags="$(LDFLAGS)" -o dist/tsm2timescale ./cmd/tsm2timescale

build-linux:
	mkdir -p dist
	$(call RUN_GO_CROSS,linux,amd64) build -trimpath -ldflags="$(LDFLAGS)" -o dist/tsm2timescale-linux-amd64 ./cmd/tsm2timescale

build-windows:
	mkdir -p dist
	$(call RUN_GO_CROSS,windows,amd64) build -trimpath -ldflags="$(LDFLAGS)" -o dist/tsm2timescale-windows-amd64.exe ./cmd/tsm2timescale

build-darwin:
	mkdir -p dist
	$(call RUN_GO_CROSS,darwin,arm64) build -trimpath -ldflags="$(LDFLAGS)" -o dist/tsm2timescale-darwin-arm64 ./cmd/tsm2timescale

build-all: build-linux build-windows build-darwin
