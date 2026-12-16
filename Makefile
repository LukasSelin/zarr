# Everything CI runs, runnable here. MODULES is the seven modules of this
# repository; each is built, tested and linted on its own.
MODULES := . s3 gcs azblob zstd geodb pycompare

GOLANGCI_VERSION := v2.13.2
CONFIG := $(abspath .golangci.yml)
FUZZTIME ?= 30s
# Tracked and new-but-not-yet-committed alike, ignored files left out.
GOFILES = $(shell git ls-files --cached --others --exclude-standard '*.go')

.PHONY: all check test race lint vuln published tidy tidy-check update-go fmt fmt-check fuzz tools clean

## check: what CI checks, in the order it fails fastest
check: fmt-check lint test published vuln

## test: every module's tests, with the race detector and goleak
test race:
	@for m in $(MODULES); do \
	    echo "==> test $$m"; \
	    (cd $$m && go test -race -count=1 ./...) || exit 1; \
	done

## lint: golangci-lint over every module, with the config at the root
lint:
	@for m in $(MODULES); do \
	    echo "==> lint $$m"; \
	    (cd $$m && golangci-lint run --config $(CONFIG) ./...) || exit 1; \
	done

## vuln: govulncheck over every module, each on the Go its toolchain line
## names, whichever Go is installed here. It reports the standard library
## too, so an out-of-date toolchain shows up here rather than in production.
## CI scans as Linux; GOOS=linux make vuln does the same.
vuln:
	@bash scripts/vuln.sh $(MODULES)

## published: build and test s3, gcs, azblob, zstd and geodb against the core their go.mod
## requires, with the replace dropped, as a consumer gets them. It fails if a
## sub-module requires a core that was never tagged, or uses what the tag it
## requires does not have: tag the core first, then require the tag.
published:
	@bash scripts/published.sh

## tidy: go mod tidy every module
tidy:
	@for m in $(MODULES); do \
	    echo "==> tidy $$m"; \
	    (cd $$m && go mod tidy) || exit 1; \
	done

## tidy-check: fail if tidy would change anything. It wants a clean tree, so
## it is for CI; here, run `make tidy` and read what it did.
tidy-check: tidy
	@git diff --exit-code -- '*go.mod' '*go.sum' \
	    || { echo "go.mod or go.sum was not tidy: commit the change above"; exit 1; }

## update-go: what Dependabot cannot do, and what dependabot-tidy.yml does on
## each of its pull requests: every toolchain line to the newest patch release
## of its Go minor, every requirement with a vulnerability govulncheck finds
## called to the version that fixes it, then go mod tidy every module
update-go:
	@bash scripts/update-go.sh $(MODULES)

## fmt: gofmt every Go file in place
fmt:
	@out=$$(gofmt -l -w $(GOFILES)); \
	if [ -n "$$out" ]; then echo "rewrote:"; echo "$$out"; else echo "already formatted"; fi

## fmt-check: fail if anything is not gofmt'd, without writing to the tree
fmt-check:
	@out=$$(gofmt -l $(GOFILES)); \
	if [ -n "$$out" ]; then echo "not gofmt'd:"; echo "$$out"; exit 1; fi; \
	echo "gofmt: clean"

## fuzz: run each fuzz target for FUZZTIME (default 30s)
fuzz:
	@for t in FuzzMetadata FuzzOpenAndRead FuzzMetadataV2 FuzzOpenAndReadV2 \
	          FuzzBytesCodec FuzzGzipCodec FuzzZlibCodec FuzzCRC32CCodec \
	          FuzzShard FuzzShardIndex FuzzHTTPRange; do \
	    echo "==> fuzz $$t"; \
	    go test -run '^$$' -fuzz "^$$t\$$" -fuzztime $(FUZZTIME) . || exit 1; \
	done
	@echo "==> fuzz FuzzDecode (zstd)"
	@cd zstd && go test -run '^$$' -fuzz '^FuzzDecode$$' -fuzztime $(FUZZTIME) .

## tools: install the linters this repository uses
tools:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION)
	go install golang.org/x/vuln/cmd/govulncheck@latest

## clean: remove test binaries and the fuzz cache
clean:
	go clean -testcache -fuzzcache
	rm -f *.test *.test.exe

all: check
