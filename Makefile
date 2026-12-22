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
# named packages, so the ANTLR output trips `unreachable` ~95 times no matter
# which packages are listed — any vetted package that transitively imports
# internal/cypher/parser is affected. Those packages are vetted with that one
# analyser off (VETLAX); everything outside the parser's import closure keeps
# it (VETSTRICT). golangci-lint's govet is the backstop for hand-written files
# in VETLAX packages: it skips files carrying the "Code generated ...
# DO NOT EDIT." header.
GENDIRS     := internal/rpc internal/cypher/parser sidecar/triegraph/rpc
# Packages that transitively import the generated parser (regenerate with:
# go list -f '{{.ImportPath}} {{.Deps}}' ./... | grep cypher/parser | cut -d' ' -f1).
# A package newly importing the parser fails the strict pass — move it here.
VETSTRICT   := ./internal/analytics/ ./internal/arena/ ./internal/bolt/ \
	./internal/catalog/ ./internal/exec/ ./internal/hdrf/ ./internal/hlc/ \
	./internal/index/ ./internal/kv/ ./internal/obs/ ./internal/pattern/ \
	./internal/pd/ ./internal/pie/... ./internal/procs/ ./internal/raftdb/ ./internal/raftx/ \
	./internal/rpc/ ./internal/txn/
# NOTE: internal_docs/analyze-evidence is deliberately NOT listed: internal_docs/
# is gitignored local tooling, so the directory does not exist on CI runners
# and `go vet` fails stat-ing it (CI broke on exactly this).
VETLAX      := ./internal/cypher/... ./internal/plan/ ./internal/server/ \
	./internal/cluster/ ./internal/ingest/ ./internal/ldbc/ ./internal/snbgen/ \
	./cmd/... ./test/cluster/ ./test/acceptance/

.PHONY: all build test race sidecar-test badger-patch-test vet lint fmt-check tools proto grammar drift-check ci chaos \
	bench-all bench-gc fuzz-parser clean

all: build

build:
	$(GO) build ./...

# An explicit per-package timeout rather than go test's 10-minute default:
# test/cluster alone runs ~9.5 minutes under -race (599.4s measured on
# 2026-12-05), so the default would fail CI on a slow runner rather than on
# a wrong answer. 30 minutes still catches a hang.
TESTTIMEOUT := 30m

test:
	$(GO) test -timeout $(TESTTIMEOUT) ./...

race:
	$(GO) test -race -timeout $(TESTTIMEOUT) ./...

# The Python sidecar's own tests. Skipped, never failed, where uv is
# absent: the Go tests that drive the sidecar do the same.
sidecar-test:
	@if command -v uv >/dev/null 2>&1; then \
	  (cd sidecar && uv run --extra test --extra pyg pytest -q); \
	else \
	  echo "uv not installed — skipping sidecar tests"; \
	fi

# Two passes, because a build tag hides files from the toolchain entirely.
# The second covers test/chaos, which is tagged `chaos` and was therefore
# invisible to vet and to the linter alike.
#
# The parser closure (VETLAX) keeps -unreachable=false only because `go vet`
# analyses dependencies too: the generated ANTLR parser trips that analyser
# ~95 times and fails vet for every importer. VETSTRICT keeps the full
# analyser set.
vet:
	$(GO) vet $(VETSTRICT)
	$(GO) vet -unreachable=false $(VETLAX)
	$(GO) vet -tags chaos ./test/chaos/...
	$(GO) vet -tags boltgate ./test/bolt/ ./test/chaos/
	$(GO) vet -tags crashpoints ./internal/txn/
	$(GO) vet -tags gate ./test/cluster/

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
	mkdir -p internal/rpc sidecar/triegraph/rpc
	PATH="$(GOBIN_DIR):$$PATH" $(PROTOC) --proto_path=. \
	  --go_out=. --go_opt=module=triegraph \
	  --go-grpc_out=. --go-grpc_opt=module=triegraph \
	  proto/raft.proto proto/cluster.proto proto/pd.proto proto/expand.proto proto/pie.proto proto/sampling.proto
	# The Python sidecar's stubs, from the same IDL. --proto_path=proto so
	# the module is sampling_pb2, not proto/sampling_pb2; the grpc plugin
	# emits an absolute import that the sed makes package-relative.
	# grpcio-tools is pinned exactly (not >=) because the generated code embeds
	# its protobuf runtime version — a bump changes committed output and must
	# regenerate and commit the stubs, not just tick the pin.
	@if command -v uv >/dev/null 2>&1; then \
	  uv run --directory sidecar --with 'grpcio-tools==1.84.0' python -m grpc_tools.protoc \
	    --proto_path=../proto --python_out=triegraph/rpc --grpc_python_out=triegraph/rpc sampling.proto && \
	  sed -i.bak 's/^import sampling_pb2 as sampling__pb2/from . import sampling_pb2 as sampling__pb2/' \
	    sidecar/triegraph/rpc/sampling_pb2_grpc.py && rm -f sidecar/triegraph/rpc/sampling_pb2_grpc.py.bak; \
	else \
	  echo "uv not installed — Python stubs not regenerated"; \
	fi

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
# Gate status: the 30-minute exit run PASSED 4/4 on 2026-08-30 (see
# internal_docs/IMPLEMENTATION-STATUS.md §4, M2-8). A red run today is a live
# defect or a harness regression, not background noise — investigate it.
.PHONY: chaos
chaos:
	$(GO) test -count=1 -tags chaos ./test/chaos/ -v -timeout 45m

# bolt-gate is the M5-1 gate: the official Neo4j Go driver against a
# three-node managed cluster (docs/m5-1-gate.md). NOT part of `ci`: it
# starts clusters in-process and as real daemons (the kill-mid-commit tests
# build triegraphd with the crashpoints tag), about two minutes.
.PHONY: bolt-gate
bolt-gate:
	$(GO) test -count=1 -tags boltgate ./test/bolt/ -v -timeout 20m

drift-check: proto
	@if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then \
	  git diff --exit-code -- $(GENDIRS) || { \
	    echo "generated code drift — run 'make proto grammar' and commit"; exit 1; }; \
	fi
# Grammar gap, documented rather than wired: drift-check regenerates proto
# but NOT the ANTLR parser — `make grammar` downloads two .g4 files from a
# third-party mirror, so regenerating here would make every CI run depend on
# someone else's uptime. Consequence: parser drift (a regenerated parser that
# differs from the committed one) is NOT caught by CI; `make grammar` +
# `git diff --exit-code -- internal/cypher/parser` is the manual equivalent.
# Wiring the .g4 fetch into drift-check is a ~5-line change gated on vendoring
# the grammars instead of curling them per run.

# --- verification --------------------------------------------------------

# fmt-check runs first: it is the cheapest check and the one most likely to
# be the reason a diff is noisy.
# third_party/badger is Badger v4.9.6 with a local patch (see its PATCHES.md).
# It is its own module, so ./... above never reaches it: run the patch's
# regression test and Badger's own compaction tests here.
badger-patch-test:
	cd third_party/badger && $(GO) test -count=1 -timeout 10m \
	  -run 'TestL0ToL0|TestCompaction|TestL0|TestDiscard|TestDeletedKeyReappears|TestKeyVersions|TestSameLevel|TestCheckOverlap|TestLevelGet|TestStaleDataCleanup|TestFillTableCleanup' .

ci: fmt-check vet lint test race sidecar-test badger-patch-test drift-check

# Parse is network-facing; FuzzParse asserts it never panics and never
# returns neither a statement nor a classified error.
#
# FUZZMINTIME caps how long the engine spends shrinking each newly
# interesting input. The default is 60s per input, during which the workers
# report no progress — on a fixed FUZZTIME budget that is most of the run.
# Dropping it to 2s raised throughput from ~0.5M to ~4M execs per minute.
FUZZTIME    ?= 60s
FUZZMINTIME ?= 2s

# Wrapped: see scripts/fuzz-once-more.sh for the engine deadline it retries.
fuzz-parser:
	bash scripts/fuzz-once-more.sh $(GO) test ./internal/cypher/ -run '^$$' -fuzz FuzzParse \
	  -fuzztime $(FUZZTIME) -fuzzminimizetime $(FUZZMINTIME)

bench-gc:
	$(GO) test -run '^$$' -bench GCPause -benchtime=100x -benchmem ./internal/arena/

# bench-all runs every benchmark in the tree for ad-hoc profiling. It is
# NOT an NFR gate: no threshold is asserted and shared-hardware numbers prove
# nothing about NFR-1/4/8 (see IMPLEMENTATION-STATUS.md §4, M2-8). Named
# bench-all rather than bench so no target claims an NFR measurement it does
# not do.
bench-all:
	$(GO) test -bench=. -benchmem ./...

clean:
	rm -rf internal/rpc/*.pb.go internal/cypher/parser