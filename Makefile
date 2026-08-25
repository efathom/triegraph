# Triegraph build orchestration (plan §2.2). Codegen is hermetic and CI-checked:
# generated files are committed; CI regenerates and fails on diff.
#
# The repo is a Go workspace of two modules: the root module (cmd/, internal/)
# and the nested core/ module (verified graph primitives). `ci` covers both.

GO          ?= go
PROTOC      ?= protoc
# openCypher grammars are split CypherLexer.g4 + CypherParser.g4; the
# official openCypher repo's monolithic Cypher.g4 has been removed (404),
# so we source the grammars-v4 mirror (same upstream, Apache-2.0).
LEXER_URL   ?= https://raw.githubusercontent.com/antlr/grammars-v4/master/cypher/CypherLexer.g4
PARSER_URL  ?= https://raw.githubusercontent.com/antlr/grammars-v4/master/cypher/CypherParser.g4
ANTLR_JAR   ?= .tools/antlr-4.13.1-complete.jar
ANTLR_DL    ?= https://www.antlr.org/download/antlr-4.13.1-complete.jar
# brew's openjdk is keg-only; point JAVA at the full path if `java` is missing.
JAVA        ?= java

# Generated code (ANTLR output) is excluded from vet/lint: the generated
# parser trips `unreachable code` several hundred times, which would fail
# `make ci` on every run. GENDIRS is the single source of truth for what
# codegen owns; drift-check uses the same list.
# Directories owned by codegen. `go vet` analyses dependencies as well as the
# named packages, so these cannot be excluded by package selection — the ANTLR
# output trips `unreachable` ~95 times and fails the root module's vet no
# matter which packages are listed. The root module therefore drops that one
# analyser; golangci-lint still reports unreachable code in hand-written files,
# because it skips files carrying the "Code generated ... DO NOT EDIT." header.
# The core/ module has no generated code and runs the full analyser set.
GENDIRS     := internal/rpc internal/cypher/parser
VETFLAGS    ?= -unreachable=false

.PHONY: all build test race vet core-vet lint fmt-check proto grammar drift-check ci \
	bench bench-gc fuzz-parser core-test core-race clean

all: build

build:
	$(GO) build ./...

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

vet:
	$(GO) vet $(VETFLAGS) ./...

# Generated code is excluded; everything hand-written must be gofmt-clean.
# `gofmt -l` prints offending files and exits 0, so the exit status has to
# be derived from the output or an unformatted tree passes CI silently.
fmt-check:
	@bad=$$($(GO)fmt -l . ./core 2>/dev/null | grep -v -e '^internal/rpc/' -e '^internal/cypher/parser/' -e '/internal/rpc/' -e '/internal/cypher/parser/' || true); \
	if [ -n "$$bad" ]; then \
	  echo "not gofmt-clean:"; echo "$$bad"; \
	  echo "run: gofmt -w ."; \
	  exit 1; \
	fi

core-vet:
	cd core && $(GO) vet ./...

core-test:
	cd core && $(GO) test ./...

core-race:
	cd core && $(GO) test -race ./...

lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
	  golangci-lint run ./... && cd core && golangci-lint run ./...; \
	elif [ -n "$$LINT_OPTIONAL" ]; then \
	  echo "golangci-lint not installed — skipping (LINT_OPTIONAL is set)"; \
	else \
	  echo "golangci-lint is not installed."; \
	  echo "CI must not pass because a check could not run: install it, or set"; \
	  echo "LINT_OPTIONAL=1 to acknowledge that this run is not fully linted."; \
	  exit 1; \
	fi

# --- codegen ------------------------------------------------------------

proto:
	mkdir -p internal/rpc
	$(PROTOC) --proto_path=proto \
	  --go_out=internal/rpc --go_opt=paths=source_relative \
	  --go-grpc_out=internal/rpc --go-grpc_opt=paths=source_relative \
	  proto/sampling.proto proto/admin.proto proto/delta.proto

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

# generated output must match the committed state (checked in CI)
drift-check:
	@if git rev-parse --is-inside-work-tree >/dev/null 2>&1 \
	  && { [ -d internal/rpc ] || [ -d internal/cypher/parser ]; }; then \
	  git diff --exit-code -- $(GENDIRS) || { \
	    echo "generated code drift — run 'make proto grammar' and commit"; exit 1; }; \
	else \
	  echo "no generated code present; skipping drift check"; \
	fi

# --- verification --------------------------------------------------------

# fmt-check runs first: it is the cheapest check and the one most likely to
# be the reason a diff is noisy.
ci: fmt-check vet core-vet lint test race core-test core-race drift-check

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
	cd core && $(GO) test -run '^$$' -bench GCPause -benchtime=100x -benchmem ./arena/

bench:
	cd core && $(GO) test -bench=. -benchmem ./...

clean:
	rm -rf internal/rpc/*.pb.go internal/cypher/parser