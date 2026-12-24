.PHONY: build build-all test-fast test-gate test-coverage test-live-fskit test-live-gdrive test-live-winfsp clean-bin

GO         ?= go
BIN_DIR    ?= bin
COVER_OUT  ?= /tmp/hollow-coverage.out
FUSE_TAGS  ?= -tags cgofuse
VERSION    ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT     ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS    := -s -w \
	-X github.com/wspl/hollow/internal/version.Version=$(VERSION) \
	-X github.com/wspl/hollow/internal/version.Commit=$(COMMIT) \
	-X github.com/wspl/hollow/internal/version.Date=$(BUILD_DATE)

# Native build (macOS FUSE/FSKit if on darwin, else standard)
build:
	@mkdir -p $(BIN_DIR)
	$(GO) build -trimpath -tags cgofuse -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/hollow-darwin-fuse ./cmd/hollow

# Cross-compile release binaries into bin/ (gitignored)
build-all:
	@mkdir -p $(BIN_DIR)
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/hollow-darwin ./cmd/hollow
	$(GO) build -trimpath -tags cgofuse -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/hollow-darwin-fuse ./cmd/hollow
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/hollow-linux-amd64 ./cmd/hollow
	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/hollow-linux-arm64 ./cmd/hollow
	GOOS=windows GOARCH=amd64 CGO_ENABLED=0 $(GO) build -trimpath -tags cgofuse -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/hollow-windows-amd64.exe ./cmd/hollow
	GOOS=windows GOARCH=arm64 CGO_ENABLED=0 $(GO) build -trimpath -tags cgofuse -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/hollow-windows-arm64.exe ./cmd/hollow
	@ls -lh $(BIN_DIR)/hollow-*

# Tier-0: Daily fast feedback gate (~15s with -race)
# Runs all unit tests, Crash02 (all 9 power-loss/disk-full/offload boundaries),
# short Oracle01/Oracle02, Concur01/02/08, fast Weird regressions, and short cgofuse POSIX Oracle.
test-fast:
	$(GO) test -short $(FUSE_TAGS) -race -count=1 -timeout 150s ./...

# Tier-1: Full pre-merge -race Completeness Gate (~2-3m)
# Runs 100% of Devil D1-D13, Concur C1-C10, Weird 1-12, 3,800-step 21x21 Oracle01,
# 3s Oracle02, 18-pass Crash01 + 9-boundary Crash02, all module tests, and 1,000-op cgofuse Oracle.
test-gate:
	$(GO) test $(FUSE_TAGS) -race -count=1 -timeout 900s ./...

# Full deduplicated cross-package statement coverage audit across internal/...
test-coverage:
	$(GO) test $(FUSE_TAGS) -count=1 -timeout 900s -covermode=atomic -coverpkg=./internal/... -coverprofile=$(COVER_OUT) ./...
	@python3 -c 'import sys; from collections import defaultdict; blocks={}; hits=defaultdict(int); f=open(sys.argv[1]); next(f); [ (blocks.__setitem__(loc,int(n)), hits.__setitem__(loc,hits[loc]+int(k))) for l in f for loc,n,k in [l.split()] ]; s=defaultdict(int); c=defaultdict(int); [ (s.__setitem__(p,s[p]+n), c.__setitem__(p,c[p]+(n if hits[loc]>0 else 0))) for loc,n in blocks.items() for p in [loc.rsplit("/",1)[0]] ]; [print(f"  {p:<46} {100*c[p]/s[p]:5.1f}%  ({c[p]}/{s[p]})") for p in sorted(s)]; ts,tc=sum(s.values()),sum(c.values()); label="TOTAL (internal/...)"; print(f"  {label:<46} {100*tc/ts:5.1f}%  ({tc}/{ts})")' $(COVER_OUT)
	@rm -f $(COVER_OUT)

# Tier-2: Live macOS FSKit real-kernel torture (P1-P6 incl. mmap, unlink-while-open, parallel fsx)
test-live-fskit: build
	bash scripts/test_fskit_fsx.sh

# Tier-2: Live Google Drive + macOS FSKit torture (real OAuth/Range-GET/cold herd/GC/cold remount)
test-live-gdrive: build
	bash scripts/test_gdrive_live.sh

# Tier-2: Live Windows 11 + WinFsp real-kernel verification (W1-W7: H: + dir mount + NTFS Junction offload/restore)
test-live-winfsp:
	powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/test_winfsp_live.ps1

clean-bin:
	rm -rf $(BIN_DIR)
