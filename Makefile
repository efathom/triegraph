# Triegraph build orchestration (plan §2.2). Codegen is hermetic and CI-checked:
# generated files are committed; CI regenerates and fails on diff.
#
# The repo is a single Go module, `triegraph`: cmd/ and internal/. The nested
# core/ module and the go.work workspace were collapsed into internal/ ahead of
# M2, so one vet/test/race pass covers everything.

GO          ?= go
# openCypher grammars are split CypherLexer.g4 + CypherParser.g4; the
# official openCypher repo's monolithic Cypher.g4 has been removed (404),
# so we source the grammars-v4 mirror (same upstream, Apache-2.0).
LEXER_URL   ?= https://raw.githubusercontent.com/antlr/grammars-v4/master/cypher/CypherLexer.g4
PARSER_URL  ?= https://raw.githubusercontent.com/antlr/grammars-v4/master/cypher/CypherParser.g4
ANTLR_JAR   ?= .tools/antlr-4.13.1-complete.jar
ANTLR_DL    ?= https://www.antlr.org/download/antlr-4.13.1-complete.jar
# brew's openjdk is keg-only; point JAVA at the full path if `java` is missing.
JAVA        ?= java

# Codegen toolchain, pinned because the generated code is committed: a
# different plugin version produces a different file and drift-check fails.
# protoc-gen-go MUST match google.golang.org/protobuf in go.mod — generated
# code calls into that runtime.
PROTOC_VERSION     ?= 36.0
PROTOC_GEN_GO      ?= v1.36.11
PROTOC_GEN_GO_GRPC ?= v1.6.2
PROTOC             ?= .tools/protoc/bin/protoc
GOBIN_DIR          := $(shell $(GO) env GOPATH)/bin

# protoc ships as a platform-specific zip.
UNAME_S := $(shell uname -s)
UNAME_M := $(shell uname -m)
ifeq ($(UNAME_S),Darwin)
  PROTOC_PLAT := osx-$(if $(filter arm64,$(UNAME_M)),aarch_64,x86_64)
else
  PROTOC_PLAT := linux-$(if $(filter aarch64,$(UNAME_M)),aarch_64,x86_64)
endif
PROTOC_URL ?= https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-$(PROTOC_PLAT).zip

# Generated code (ANTLR output) is excluded from vet/lint: the generated
# parser trips `unreachable code` several hundred times, which would fail
# `make ci` on every run. GENDIRS is the single source of truth for what
# codegen owns; drift-check uses the same list.
# Directories owned by codegen. `go vet` analyses dependencies as well as the
# named packages, so these cannot be excluded by package selection — the ANTLR
# output trips `unreachable` ~95 times and fails vet no matter which packages
# are listed. The module therefore drops that one analyser; golangci-lint still
# reports unreachable code in hand-written files, because it skips files
# carrying the "Code generated ... DO NOT EDIT." header.
GENDIRS     := internal/rpc internal/cypher/parser
VETFLAGS    ?= -unreachable=false

.PHONY: all build test race vet lint fmt-check tools proto grammar drift-check ci chaos \
	bench bench-gc fuzz-parser clean

all: build

build:
	$(GO) build ./...

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

# Two passes, because a build tag hides files from the toolchain entirely.
# The second covers test/chaos, which is tagged `chaos` and was therefore
# invisible to vet and to the linter alike.
vet:
	$(GO) vet $(VETFLAGS) ./...
	$(GO) vet $(VETFLAGS) -tags chaos ./test/chaos/...

# Generated code is excluded; everything hand-written must be gofmt-clean.
# `gofmt -l` prints offending files and exits 0, so the exit status has to
# be derived from the output or an unformatted tree passes CI silently.
fmt-check:
	@bad=$$($(GO)fmt -l . 2>/dev/null | grep -v -e '^internal/rpc/' -e '^internal/cypher/parser/' || true); \
	if [ -n "$$bad" ]; then \
	  echo "not gofmt-clean:"; echo "$$bad"; \
	  echo "run: gofmt -w ."; \
	  exit 1; \
	fi

lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
	  golangci-lint run ./...; \
	elif [ -n "$$LINT_OPTIONAL" ]; then \
	  echo "golangci-lint not installed — skipping (LINT_OPTIONAL is set)"; \
	else \
	  echo "golangci-lint is not installed."; \
	  echo "CI must not pass because a check could not run: install it, or set"; \
	  echo "LINT_OPTIONAL=1 to acknowledge that this run is not fully linted."; \
	  exit 1; \
	fi

# --- codegen ------------------------------------------------------------

# tools fetches the pinned codegen toolchain into .tools/ and $GOPATH/bin.
# Idempotent and near-free on the second run. Same on-demand-download pattern
# the ANTLR jar already uses; /.tools/ is gitignored.
tools:
	@if [ ! -x $(PROTOC) ]; then \
	  echo "downloading protoc $(PROTOC_VERSION) ($(PROTOC_PLAT))"; \
	  mkdir -p .tools/protoc; \
	  curl -fsSL $(PROTOC_URL) -o .tools/protoc.zip; \
	  unzip -oq .tools/protoc.zip -d .tools/protoc; \
	  rm -f .tools/protoc.zip; \
	  chmod +x $(PROTOC); \
	fi
	@command -v protoc-gen-go >/dev/null 2>&1 || \
	  $(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO)
	@command -v protoc-gen-go-grpc >/dev/null 2>&1 || \
	  $(GO) install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC)

# --proto_path is the REPO ROOT, not proto/, so each file registers under
# "proto/raft.proto" rather than "raft.proto". go.etcd.io/raft/v3/raftpb
# already owns the global name "raft.proto", and a second registration of
# that path panics at init: "proto: file raft.proto is already registered".
#
# module=triegraph then derives the output path from go_package minus the
# module prefix, so the files still land in internal/rpc/ rather than in a
# proto/ subtree mirroring the source layout.
proto: tools
	mkdir -p internal/rpc
	PATH="$(GOBIN_DIR):$$PATH" $(PROTOC) --proto_path=. \
	  --go_out=. --go_opt=module=triegraph \
	  --go-grpc_out=. --go-grpc_opt=module=triegraph \
	  proto/raft.proto proto/cluster.proto proto/pd.proto proto/expand.proto proto/pie.proto

grammar:
	mkdir -p .tools internal/cypher/grammar internal/cypher/parser
	@if [ ! -f $(ANTLR_JAR) ]; then \
	  echo "downloading $(ANTLR_JAR)"; \
	  curl -fsSL $(ANTLR_DL) -o $(ANTLR_JAR); \
	fi
	curl -fsSL $(LEXER_URL) -o internal/cypher/grammar/CypherLexer.g4
	curl -fsSL $(PARSER_URL) -o internal/cypher/grammar/CypherParser.g4
	rm -rf /tmp/cypher_gen
	mkdir -p /tmp/cypher_gen
	cp internal/cypher/grammar/CypherLexer.g4 internal/cypher/grammar/CypherParser.g4 /tmp/cypher_gen/
	$(JAVA) -jar $(ANTLR_JAR) -Dlanguage=Go -package parser \
	  -o /tmp/cypher_gen /tmp/cypher_gen/CypherLexer.g4
	$(JAVA) -jar $(ANTLR_JAR) -Dlanguage=Go -package parser -visitor \
	  -o /tmp/cypher_gen /tmp/cypher_gen/CypherParser.g4
	cp /tmp/cypher_gen/*.go internal/cypher/parser/

# Generated output must match the committed state. proto is regenerated here
# rather than merely diffed: a stale commit and a clean working tree are
# indistinguishable otherwise, which is exactly the failure this guards.
#
# The grammar half is NOT regenerated — `make grammar` downloads two .g4 files
# from a third-party mirror on every run, so wiring it into `ci` would make
# every build depend on someone else's uptime. It stays a dirty-tree check.
# chaos runs the nemesis harness against real processes. NOT part of `ci`:
# it spawns six daemons and takes ~2 minutes, or 30 with CHAOS_MINUTES=30,
# which is the M2 exit criterion.
#
# It is expected to FAIL its bank-invariant assertion today — the harness
# found a real defect in internal/txn's 2PC path (see test/chaos's package
# doc). The divergence assertion passes.
.PHONY: chaos
chaos:
	$(GO) test -tags chaos ./test/chaos/ -v -timeout 45m

drift-check: proto
	@if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then \
	  git diff --exit-code -- $(GENDIRS) || { \
	    echo "generated code drift — run 'make proto grammar' and commit"; exit 1; }; \
	fi

# --- verification --------------------------------------------------------

# fmt-check runs first: it is the cheapest check and the one most likely to
# be the reason a diff is noisy.
ci: fmt-check vet lint test race drift-check

# Parse is network-facing; FuzzParse asserts it never panics and never
# returns neither a statement nor a classified error.
#
# FUZZMINTIME caps how long the engine spends shrinking each newly
# interesting input. The default is 60s per input, during which the workers
# report no progress — on a fixed FUZZTIME budget that is most of the run.
# Dropping it to 2s raised throughput from ~0.5M to ~4M execs per minute.
FUZZTIME    ?= 60s
FUZZMINTIME ?= 2s

fuzz-parser:
	$(GO) test ./internal/cypher/ -run '^$$' -fuzz FuzzParse \
	  -fuzztime $(FUZZTIME) -fuzzminimizetime $(FUZZMINTIME)

bench-gc:
	$(GO) test -run '^$$' -bench GCPause -benchtime=100x -benchmem ./internal/arena/

bench:
	$(GO) test -bench=. -benchmem ./...

clean:
	rm -rf internal/rpc/*.pb.go internal/cypher/parser