VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
GO ?= go

.PHONY: build build-linux-amd64 build-linux-arm64 vet test e2e e2e-native e2e-linux clean

build: build-linux-amd64 build-linux-arm64

build-linux-amd64:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o dist/depfloy-queue-linux-amd64 ./cmd/depfloy-queue

build-linux-arm64:
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO) build -trimpath -ldflags '$(LDFLAGS)' -o dist/depfloy-queue-linux-arm64 ./cmd/depfloy-queue

vet:
	$(GO) vet ./...
	cd test/e2e && $(GO) vet ./...

# The only Go tests are the E2E driver's; this runs vet and the race detector on everything.
test: vet
	$(GO) test -race ./...
	cd test/e2e && $(GO) vet ./... && $(GO) test -race -c -o /dev/null .

# Full E2E: native run (race-built manager) + Linux run in a throwaway container.
e2e:
	test/e2e/run.sh

e2e-native:
	test/e2e/run.sh --native-only

e2e-linux:
	test/e2e/run.sh --linux-only

clean:
	rm -rf dist
