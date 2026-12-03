# nanobpmn — Orchestration Cluster REST layer code generation (Rust / rust-axum).
#
# Quick start:
#   make setup       — check the toolchain (rust, uv, java), provision the Python
#                      build env via `uv sync`, then generate the REST stubs.
#   make all         — build nano top-to-bottom: generate the REST stubs, then
#                      compile the gateway (server) and ProcessOS (debug).
#   make all-release — same, but build optimized release binaries of the gateway
#                      (nano) and ProcessOS.
#   make release     — the optimized self-contained distribution (gateway with the
#                      embedded web console + Swagger).
#   make debug       — the same full self-contained stack as `make release`, but an
#                      unoptimized debug build — far faster to compile, for a tight
#                      local iteration loop.
#
# `make generate` produces the Rust REST layer + server stubs from spec/; the
# output under generated/ and server/src/stub_impls.rs is git-ignored.

SHELL := /usr/bin/env bash
# Resolve the project root whitespace-safely (#1716). $(CURDIR) is the
# directory make is running in, set by make itself with the spaced path intact
# — unlike $(abspath)/$(dir)/$(lastword $(MAKEFILE_LIST)), which word-split a
# checkout path containing a space (make lists are whitespace-separated). The
# supported invocation is `make -C <dir>` / `cd <dir> && make`, which chdir
# into the checkout so $(CURDIR) IS the project root. (`make -f <spaced
# path>/Makefile` from a space-free cwd is NOT a supported workflow: GNU make
# cannot express a spaced path in a prerequisite, so the codegen file targets
# already cannot work from a spaced checkout — see the note below.)
PROJECT_ROOT := $(CURDIR)
GENERATED_DIR := $(PROJECT_ROOT)/generated
CONSOLE_GENERATED_DIR := $(PROJECT_ROOT)/generated-console
STUB_IMPLS := $(PROJECT_ROOT)/server/src/stub_impls.rs
# Spec-generated response-contract bundle (issue #1011); git-ignored like the
# stub, regenerated from spec/ by scripts/gen-response-contract.py.
RESPONSE_CONTRACT := $(PROJECT_ROOT)/server/src/response_contract_schema.json
ENGINE_DIR := $(PROJECT_ROOT)/engine-core
CONSOLE_DIR := $(PROJECT_ROOT)/console
PROCESSOS_DIR := $(PROJECT_ROOT)/processos
WASM_DIR := $(PROJECT_ROOT)/engine-wasm
# The ONE pinned wasm-pack version (`make install-wasm-pack`; CI and release
# workflows install through that target). engine-wasm/pkg is not committed
# (#668), so wasm-pack is required to build it.
WASM_PACK_VERSION := 0.15.0
READ_MODEL_DIR := $(PROJECT_ROOT)/read-model
UV := uv

# Spec inputs for the generated crates. Listing these as prerequisites of the
# codegen targets makes `make` regenerate when the spec (or its generator
# config/patches/script) changes — otherwise, once generated/ exists, make
# treats it as up to date forever and a spec change silently leaves the crate
# stale (e.g. new endpoints added to spec-console/console-api.yaml fail the
# release build with "cannot find type ...PathParams").
REST_SPEC_SRCS := $(wildcard $(PROJECT_ROOT)/spec/*.yaml) \
	$(wildcard $(PROJECT_ROOT)/spec-patches/*.yaml) \
	$(PROJECT_ROOT)/openapi-generator-config.yaml \
	$(PROJECT_ROOT)/scripts/generate.sh \
	$(PROJECT_ROOT)/scripts/lib-openapi-generator.sh
CONSOLE_SPEC_SRCS := $(PROJECT_ROOT)/spec-console/console-api.yaml \
	$(PROJECT_ROOT)/openapi-generator-config-console.yaml \
	$(PROJECT_ROOT)/scripts/generate-console.sh \
	$(PROJECT_ROOT)/scripts/lib-openapi-generator.sh

# Canonical formatter: pinned nightly rustfmt. The repo's rustfmt.toml uses
# unstable options (group_imports), which stable `cargo fmt` silently ignores —
# producing import-ordering drift. Always format via this toolchain so the tree
# matches the `make fmt-check` CI gate. Bump deliberately (single style commit).
# make lists are whitespace-separated, so a path containing a space cannot be
# a list element directly (#1716). Encode spaces as `~` (never present in
# these directory names, and never produced by `mktemp` — unlike `+`, which a
# `tr` decode would also hit in a random mktemp suffix); recipes decode with
# $(subst ~,$(SPACE),word).
# NOTE: encode/decode are = (recursive) so $(SPACE) is expanded at use time —
# at define time $(SPACE) is still empty (it is set just below). `decode` is
# currently unused: the only make list holding paths is FMT_CRATES (below),
# whose recipes decode in the shell with `tr '~' ' '` — a make-level decode
# would inject a literal space into the recipe line, which the shell would
# word-split again. Kept as the canonical pair for future path lists.
EMPTY :=
SPACE := $(EMPTY) $(EMPTY)
encode = $(subst $(SPACE),~,$(1))
decode = $(subst ~,$(SPACE),$(1))

FMT_TOOLCHAIN := nightly-2026-06-26
# FMT_CRATES is a make list, whose entries are whitespace-separated — a
# checkout path containing a space would split one crate dir into two "words"
# (#1716). Each entry is space-encoded individually (a `$(foreach …,$(call
# encode,$d))` would split on the space BEFORE encode sees it); the
# fmt/fmt-check recipes decode with `tr '~' ' '` in the shell (a make-level
# decode would inject a literal space into the recipe line, which the shell
# would word-split again).
FMT_CRATES := $(call encode,$(ENGINE_DIR)) $(call encode,$(PROJECT_ROOT)/server) \
	$(call encode,$(PROCESSOS_DIR)) $(call encode,$(WASM_DIR)) $(call encode,$(READ_MODEL_DIR))

# Checkout paths containing a space (#1716). Two distinct failure classes:
#
# 1. tikv-jemalloc-sys's autoconf `configure` word-splits a spaced build
#    directory, so the server `heapprof` feature cannot build when
#    CARGO_TARGET_DIR resolves under a spaced checkout path (macOS agent
#    workspaces live under `~/Library/Application Support/…`). When the
#    checkout path contains a space and the caller has NOT chosen a target
#    dir, we redirect cargo's target dir to a space-free per-checkout hash
#    under the (space-free) XDG data home. Consumers of a built artifact
#    (engine-core/scripts/verify-wasm-ffi.mjs, emit-dist.mjs) resolve Cargo's
#    EFFECTIVE target dir via lib-cargo-target-dir.mjs rather than assuming
#    engine-core/target. An explicit CARGO_TARGET_DIR that is relative or has a
#    space fails fast with a clear message instead of an autoconf error that
#    looks like a toolchain bug.
# 2. GNU make cannot express a prerequisite whose path contains a space
#    (whitespace is the prerequisite separator and backslash-escaping is not
#    honored on target/prerequisite lines), so the file-target rules for the
#    codegen artifacts ($(GENERATED_DIR)/Cargo.toml et al.) cannot work from
#    a spaced checkout. The phony targets agents run — `make fmt`,
#    `make fmt-check`, `make console-wasm`, `make generate` — carry no such
#    prerequisites and work; anything needing the codegen file targets must
#    build from a space-free checkout (scripts/new-worktree.sh) instead.
#
# Guarded by scripts/spaced-path-guard.sh.
ifneq ($(findstring $(SPACE),$(PROJECT_ROOT)),)
  ifeq ($(origin CARGO_TARGET_DIR),undefined)
    CHECKOUT_HASH := $(shell printf '%s' "$(PROJECT_ROOT)" | cksum | cut -d' ' -f1)
    export CARGO_TARGET_DIR := $(HOME)/.local/share/nanobpm/target/$(CHECKOUT_HASH)
    $(info note: checkout path contains a space; CARGO_TARGET_DIR=$(CARGO_TARGET_DIR) (jemalloc configure splits spaced paths, #1716))
  else
    # Caller chose a target dir. It must be ABSOLUTE and space-free: a relative
    # value (e.g. CARGO_TARGET_DIR=target) is space-free as text but Cargo
    # resolves it under the (spaced) workspace root, so jemalloc's configure
    # still word-splits it (#1716). Reject both failure shapes with a clear
    # message instead of an autoconf error that looks like a toolchain bug.
    #
    # Check the space FIRST: $(findstring) matches a space anywhere, whereas
    # the absolute test below uses $(filter /%,…), which word-splits a spaced
    # value and so only works once the value is known to be a single word.
    ifneq ($(findstring $(SPACE),$(CARGO_TARGET_DIR)),)
      $(error CARGO_TARGET_DIR ($(CARGO_TARGET_DIR)) contains a space: tikv-jemalloc-sys cannot build there (#1716). Point it at a space-free directory, e.g. $$HOME/.local/share/nanobpm/target)
    endif
    # Space-free now, so a single word: $(filter /%,…) is a safe absolute test.
    ifneq ($(filter /%,$(CARGO_TARGET_DIR)),$(CARGO_TARGET_DIR))
      $(error CARGO_TARGET_DIR ($(CARGO_TARGET_DIR)) is relative, so Cargo resolves it under the spaced checkout and tikv-jemalloc-sys still cannot build (#1716). Use an ABSOLUTE space-free path, e.g. $$HOME/.local/share/nanobpm/target)
    endif
  endif
endif

.DEFAULT_GOAL := build

.PHONY: setup
setup: check-deps git-merge-drivers ## Verify the toolchain, provision the Python build env (uv sync), then generate the REST stubs — run this first
	$(UV) sync
	$(MAKE) generate
	@echo
	@echo "Setup complete. Build everything with: make all"

.PHONY: bootstrap
bootstrap: setup ## Minimal fresh-clone setup: `make setup` (codegen; needs Java + uv) plus a console/dist stub if the frontend is unbuilt
	@[ -f "$(PROJECT_ROOT)/console/dist/index.html" ] || { mkdir -p "$(PROJECT_ROOT)/console/dist" && echo stub > "$(PROJECT_ROOT)/console/dist/index.html" && echo "  stubbed console/dist (build the real console with: cd console && npm install && npm run build)"; }

.PHONY: git-merge-drivers
git-merge-drivers: ## Register the `keep-ours` merge driver used by .gitattributes for checked-in derived artifacts (processos/assets/ir.gbnf). Idempotent; no-op outside a git work tree.
	@if [ "$$(git rev-parse --is-inside-work-tree 2>/dev/null)" = true ]; then \
	  git config merge.keep-ours.driver true && \
	  git config merge.keep-ours.name "keep the current side (derived artifact; regenerate + drift-guard is the source of truth)" && \
	  echo "  registered git merge driver 'keep-ours' (see .gitattributes)"; \
	fi

.PHONY: check-deps
check-deps: ## Check that the required toolchain is installed (rust, uv, java) and report optional tools
	@missing=0; \
	chk() { \
	  if command -v "$$1" >/dev/null 2>&1; then \
	    printf '  \033[32m✓\033[0m %-10s %s\n' "$$1" "$$($$2 2>&1 | head -n1)"; \
	  else \
	    printf '  \033[31m✗\033[0m %-10s MISSING — %s\n' "$$1" "$$3"; \
	    [ "$$4" = required ] && missing=1 || true; \
	  fi; \
	}; \
	echo "Required:"; \
	chk cargo "cargo --version" "install Rust via https://rustup.rs" required; \
	chk uv "uv --version" "install uv: https://docs.astral.sh/uv/getting-started/installation/" required; \
	chk java "java -version" "install a JRE/JDK 11+ for the OpenAPI generator" required; \
	echo "Optional (web console / wasm):"; \
	chk node "node --version" "install Node.js to build the console SPA" optional; \
	chk npm "npm --version" "bundled with Node.js" optional; \
	chk wasm-pack "wasm-pack --version" "make install-wasm-pack (needed by make console-wasm: engine-wasm/pkg is a build output, not committed)" optional; \
	if [ "$$missing" -ne 0 ]; then \
	  echo; echo "error: required tools are missing (see ✗ above). Install them and re-run 'make setup'."; \
	  exit 1; \
	fi

.PHONY: all
all: $(GENERATED_DIR)/Cargo.toml $(STUB_IMPLS) $(RESPONSE_CONTRACT) ## Build nano top-to-bottom: generate REST stubs, then compile the gateway (nano) and ProcessOS
	cd "$(GENERATED_DIR)" && cargo build
	cd "$(PROJECT_ROOT)/server" && cargo build
	cd "$(PROCESSOS_DIR)" && cargo build
	@echo
	@echo "Built nano top-to-bottom: generated REST crate + gateway (server) + ProcessOS."

.PHONY: all-release
all-release: $(GENERATED_DIR)/Cargo.toml $(STUB_IMPLS) $(RESPONSE_CONTRACT) ## Build optimized release binaries of nano (gateway) and ProcessOS top-to-bottom
	cd "$(GENERATED_DIR)" && cargo build --release
	cd "$(PROJECT_ROOT)/server" && cargo build --release
	cd "$(PROCESSOS_DIR)" && cargo build --release
	@echo
	@echo "Built release binaries:"
	@echo "  gateway (nano): $(PROJECT_ROOT)/server/target/release/nanobpm-gateway-rest-server"
	@echo "  ProcessOS:      $(PROCESSOS_DIR)/target/release/processos"

.PHONY: generate
generate: ## Generate the Rust REST layer + server stub impls from spec/ (needs local Java)
	./scripts/generate.sh
	./scripts/generate-console.sh

.PHONY: generate-app-manifest
generate-app-manifest: ## Generate the Urban App manifest TypeScript types from spec-app/nano-app.schema.json (ADR 0027; needs Node)
	./scripts/generate-app-manifest.sh

$(GENERATED_DIR)/Cargo.toml: $(REST_SPEC_SRCS)
	$(MAKE) generate

$(CONSOLE_GENERATED_DIR)/Cargo.toml: $(CONSOLE_SPEC_SRCS)
	./scripts/generate-console.sh

# stub_impls.rs is generated (git-ignored) and wires each REST trait method to
# its hand-written `*_impl` on ServerImpl via the delegation map in
# scripts/gen-stub-server.py. Depend on that script so a changed delegation map
# regenerates the stub: otherwise a stale local copy leaves newly wired `*_impl`
# methods reachable only from tests, and since `make release` builds the bin
# alone (no --all-targets), `warnings = "deny"` rejects them as dead code — a
# failure CI never sees because it regenerates the stub and compiles tests.
# When the generated apis already exist this is a fast, Java-free re-run of just
# the Python stub step; otherwise fall back to a full `make generate`.
#
# Placeholder guard (FORCE idiom). A leaked `// fmt stub` one-liner placeholder
# defeats a plain mtime rule: that placeholder is written deliberately by the CI
# fmt job and the pre-push hook so rustfmt can resolve the `mod stub_impls` tree
# without full codegen, and if it is left behind (e.g. a push interrupted
# mid-hook) it carries a FRESH mtime — newer than both prerequisites. Make would
# then treat stub_impls.rs as up to date and skip regeneration, so the build
# compiles the placeholder and fails with "the trait `apis::*` is not implemented
# for `ServerImpl`" for every REST tag (a failure CI never sees: its build jobs
# regenerate from a clean checkout).
#
# An order-only prune (`| prune`) does NOT fix this: Make decides the target is up
# to date from the placeholder's fresh mtime and never runs the recipe, so a prune
# that deletes the file mid-pass just leaves it missing and unregenerated. Instead
# the recipe ALWAYS runs (via the phony FORCE-stub-check prerequisite) and decides
# for itself whether to regenerate — on a missing target, a placeholder (no
# `for ServerImpl` impl), or a genuinely newer prerequisite (a changed delegation
# map / spec must still take effect). A real, current stub is left untouched, so
# its mtime is preserved and dependent server objects are not needlessly recompiled.
$(STUB_IMPLS): scripts/gen-stub-server.py $(GENERATED_DIR)/Cargo.toml FORCE-stub-check
	@need=0; \
	if [ ! -f "$(STUB_IMPLS)" ]; then need=1; \
	elif ! grep -q "for ServerImpl" "$(STUB_IMPLS)" 2>/dev/null; then need=1; \
	elif [ scripts/gen-stub-server.py -nt "$(STUB_IMPLS)" ]; then need=1; \
	elif [ "$(GENERATED_DIR)/Cargo.toml" -nt "$(STUB_IMPLS)" ]; then need=1; \
	fi; \
	if [ $$need -eq 1 ]; then \
		if [ -d "$(GENERATED_DIR)/src/apis" ]; then \
			echo "Regenerating $(STUB_IMPLS) from $(GENERATED_DIR)/src/apis"; \
			python3 scripts/gen-stub-server.py "$(GENERATED_DIR)/src/apis" "$(STUB_IMPLS)"; \
			command -v rustfmt >/dev/null 2>&1 && rustfmt --edition 2024 "$(STUB_IMPLS)" || true; \
		else \
			$(MAKE) generate; \
		fi; \
	fi

# Empty phony that forces the $(STUB_IMPLS) recipe to run every build so it can
# content-check the target (see the FORCE idiom explanation on the rule above).
# It updates no file, so it does not by itself trigger any downstream rebuild.
.PHONY: FORCE-stub-check
FORCE-stub-check:

# The response-contract bundle (issue #1011) is derived from the sanitized spec
# under build/spec/ and from gen-stub-server.py's OVERRIDES (the implemented-op
# set). Regenerate when either generator script, the spec, or the generated
# crate is newer — or when the bundle is missing. When build/spec/ isn't present
# yet (never generated) fall back to a full `make generate`, which produces it.
# Uses the FORCE idiom (like $(STUB_IMPLS)) so a missing target always
# regenerates even if a stale mtime would otherwise mark it up to date.
$(RESPONSE_CONTRACT): scripts/gen-response-contract.py scripts/gen-stub-server.py $(REST_SPEC_SRCS) $(GENERATED_DIR)/Cargo.toml FORCE-contract-check
	@need=0; \
	if [ ! -f "$(RESPONSE_CONTRACT)" ]; then need=1; \
	elif [ scripts/gen-response-contract.py -nt "$(RESPONSE_CONTRACT)" ]; then need=1; \
	elif [ scripts/gen-stub-server.py -nt "$(RESPONSE_CONTRACT)" ]; then need=1; \
	elif [ "$(GENERATED_DIR)/Cargo.toml" -nt "$(RESPONSE_CONTRACT)" ]; then need=1; \
	else \
		for spec in $(REST_SPEC_SRCS); do \
			if [ "$$spec" -nt "$(RESPONSE_CONTRACT)" ]; then need=1; break; fi; \
		done; \
	fi; \
	if [ $$need -eq 1 ]; then \
		if [ -d "$(PROJECT_ROOT)/build/spec" ]; then \
			echo "Regenerating $(RESPONSE_CONTRACT) from build/spec"; \
			$(UV) run --project "$(PROJECT_ROOT)" python scripts/gen-response-contract.py \
				"$(PROJECT_ROOT)/build/spec" rest-api.yaml "$(RESPONSE_CONTRACT)"; \
		else \
			$(MAKE) generate; \
		fi; \
	fi

.PHONY: FORCE-contract-check
FORCE-contract-check:

.PHONY: build
build: $(GENERATED_DIR)/Cargo.toml $(STUB_IMPLS) $(RESPONSE_CONTRACT) ## Compile the generated crate and the stub server
	cd "$(GENERATED_DIR)" && cargo build
	cd "$(PROJECT_ROOT)/server" && cargo build

.PHONY: release
release: $(GENERATED_DIR)/Cargo.toml $(CONSOLE_GENERATED_DIR)/Cargo.toml $(STUB_IMPLS) $(RESPONSE_CONTRACT) console-frontend ## Build the optimized self-contained distribution (gateway + embedded console + Swagger)
	@# Force the RustEmbed derive to re-run so the just-built console/dist (which
	@# release builds bake in at compile time) is embedded, even if the gateway
	@# sources are otherwise unchanged.
	touch "$(PROJECT_ROOT)/server/crates/nano-server-console/src/lib.rs"
	cd "$(PROJECT_ROOT)/server" && cargo build --release --features console
	@echo "Built self-contained distribution: $(PROJECT_ROOT)/server/target/release/nanobpm-gateway-rest-server"
	@echo "  landing /  ·  console /console  ·  API docs /swagger  ·  REST /v2"

.PHONY: debug
debug: $(GENERATED_DIR)/Cargo.toml $(CONSOLE_GENERATED_DIR)/Cargo.toml $(STUB_IMPLS) $(RESPONSE_CONTRACT) console-frontend ## Full self-contained stack (gateway + embedded console + Swagger) as an UNOPTIMIZED debug build — same as `release` but far faster to compile, for a tight local loop
	@# Force the RustEmbed derive to re-run so the just-built console/dist is
	@# embedded, even if the gateway sources are otherwise unchanged (mirrors
	@# `release`; the embed is a compile-time bake regardless of profile).
	touch "$(PROJECT_ROOT)/server/crates/nano-server-console/src/lib.rs"
	cd "$(PROJECT_ROOT)/server" && cargo build --features console
	@echo "Built self-contained debug distribution: $(PROJECT_ROOT)/server/target/debug/nanobpm-gateway-rest-server"
	@echo "  landing /  ·  console /console  ·  API docs /swagger  ·  REST /v2"

.PHONY: release-gateway
release-gateway: $(GENERATED_DIR)/Cargo.toml $(STUB_IMPLS) $(RESPONSE_CONTRACT) ## Build the optimized API-only gateway (no web console)
	cd "$(PROJECT_ROOT)/server" && cargo build --release
	@echo "Built API-only gateway: $(PROJECT_ROOT)/server/target/release/nanobpm-gateway-rest-server"

# ---------------------------------------------------------------------------
# Local cross-compilation of the gateway for Linux and Windows targets — the same
# recipe CI uses in .github/workflows/publish-c8ctl-binaries.yml. Linux uses
# cargo-zigbuild + a glibc floor; Windows uses cargo-xwin (the msvc ABI CI ships,
# which CI builds natively on a windows-2022 runner). So you can produce dev builds
# for a Linux x86-64 box, a Raspberry Pi (ARMv7), or Windows x64 from any host
# without Docker. Needs zig + cargo-zigbuild (Linux) or cargo-xwin (Windows); the
# script checks and prints install hints. Output lands in dist/ (git-ignored).
#
#   make cross-linux-x64      -> Linux x86-64  (x86_64-unknown-linux-gnu)
#   make cross-linux-armv7    -> Raspberry Pi  (armv7-unknown-linux-gnueabihf)
#   make cross-linux-arm64    -> Linux ARM64   (aarch64-unknown-linux-gnu)
#   make cross-linux-armv6    -> ARMv6 (Pi 1/Zero)  (arm-unknown-linux-gnueabihf)
#   make cross-linux          -> x64 + armv7 (the two you test on)
#   make cross-windows        -> Windows x64   (x86_64-pc-windows-msvc)
#   make cross TARGET=<triple> [GLIBC=2.31] [CROSS_ARGS=--no-console]  -> generic
#
# These share `release`'s prerequisites, so the REST layer + embedded console are
# (re)generated first; pass CROSS_ARGS=--no-console for a faster API-only binary
# (which also drops the console prerequisites below, so nothing console is built).
GLIBC ?= 2.31
CROSS_ARGS ?=
# The console prerequisites (built web SPA + generated-console crate) are only
# needed for the default `--features console` build. When CROSS_ARGS opts out
# with --no-console, drop them so an API-only cross-build doesn't build the SPA.
CROSS_CONSOLE_PREREQS := $(CONSOLE_GENERATED_DIR)/Cargo.toml console-frontend
CROSS_PREREQS := $(GENERATED_DIR)/Cargo.toml $(STUB_IMPLS) $(RESPONSE_CONTRACT) \
	$(if $(filter --no-console,$(CROSS_ARGS)),,$(CROSS_CONSOLE_PREREQS))

.PHONY: cross
cross: $(CROSS_PREREQS) ## Cross-compile the gateway for TARGET=<rust-triple> (GLIBC floor default 2.31; extra flags via CROSS_ARGS, e.g. --no-console)
	@test -n "$(TARGET)" || { echo "Set TARGET=<rust-triple>, e.g. make cross TARGET=armv7-unknown-linux-gnueabihf" >&2; exit 2; }
	"$(PROJECT_ROOT)/scripts/cross-build.sh" "$(TARGET)" --glibc "$(GLIBC)" $(CROSS_ARGS)

.PHONY: cross-linux-x64
cross-linux-x64: $(CROSS_PREREQS) ## Cross-compile the gateway (release; embedded console unless CROSS_ARGS=--no-console) for Linux x86-64 -> dist/
	"$(PROJECT_ROOT)/scripts/cross-build.sh" x86_64-unknown-linux-gnu --glibc "$(GLIBC)" $(CROSS_ARGS)

.PHONY: cross-linux-armv7
cross-linux-armv7: $(CROSS_PREREQS) ## Cross-compile the gateway (release; embedded console unless CROSS_ARGS=--no-console) for Raspberry Pi ARMv7 -> dist/
	"$(PROJECT_ROOT)/scripts/cross-build.sh" armv7-unknown-linux-gnueabihf --glibc "$(GLIBC)" $(CROSS_ARGS)

.PHONY: cross-linux-arm64
cross-linux-arm64: $(CROSS_PREREQS) ## Cross-compile the gateway (release; embedded console unless CROSS_ARGS=--no-console) for Linux ARM64 -> dist/
	"$(PROJECT_ROOT)/scripts/cross-build.sh" aarch64-unknown-linux-gnu --glibc "$(GLIBC)" $(CROSS_ARGS)

.PHONY: cross-linux-armv6
cross-linux-armv6: $(CROSS_PREREQS) ## Cross-compile the gateway (release; embedded console unless CROSS_ARGS=--no-console) for ARMv6 (Pi 1/Zero) -> dist/
	"$(PROJECT_ROOT)/scripts/cross-build.sh" arm-unknown-linux-gnueabihf --glibc "$(GLIBC)" $(CROSS_ARGS)

.PHONY: cross-linux
cross-linux: cross-linux-x64 cross-linux-armv7 ## Cross-compile the gateway for both Linux x86-64 and Raspberry Pi ARMv7 -> dist/

.PHONY: cross-windows
cross-windows: $(CROSS_PREREQS) ## Cross-compile the gateway (release; embedded console unless CROSS_ARGS=--no-console) for Windows x64 (msvc) -> dist/
	"$(PROJECT_ROOT)/scripts/cross-build.sh" x86_64-pc-windows-msvc $(CROSS_ARGS)

.PHONY: console-frontend
console-frontend: console-wasm ## Build the web console SPA (console/ -> console/dist)
	cd "$(CONSOLE_DIR)" && npm install && npm run build

# #2375: when WASM_PACK_CACHE is set (CI, ./.github/actions/wasm-pack-cache),
# re-verify the tool cache after every wasm-pack build. On a cold cache
# wasm-pack downloads wasm-bindgen/wasm-opt during the build itself, after the
# composite's restore-time verification ran, so a tampered download must still
# fail the build (and so is never saved to the cache: actions/cache saves only
# on success). Unset (local builds): no-op.
WASM_PACK_CACHE_VERIFY = if [ -n "$${WASM_PACK_CACHE:-}" ]; then \
	wb="$$(node "$(PROJECT_ROOT)/scripts/cache-checksums.mjs" locked "$(PROJECT_ROOT)/engine-wasm/Cargo.lock" wasm-bindgen)" && \
	node "$(PROJECT_ROOT)/scripts/cache-checksums.mjs" verify-dir "$$WASM_PACK_CACHE" \
		"$(PROJECT_ROOT)/.github/cache-checksums/wasm-pack-tools/wasm-bindgen-$$wb.sha256" \
		"$(PROJECT_ROOT)/.github/cache-checksums/wasm-pack-tools/wasm-pack-$(WASM_PACK_VERSION).sha256"; \
	fi
.PHONY: console-wasm
console-wasm: ## Regenerate the in-browser engine package (engine-wasm -> engine-wasm/pkg, the @nanobpm/engine-wasm package). Builds BOTH subpath variants: lean (pkg/lean) and read-model (pkg/readmodel). engine-wasm/pkg is a gitignored build output (#668), so this is the ONLY way to get it: needs wasm-pack and, for the read-model build, an LLVM clang with a wasm backend (see below). Fails if wasm-pack is absent.
	@set -e; \
	$(WASM_REST_CODEGEN); \
	if command -v wasm-pack >/dev/null 2>&1; then \
		echo "Regenerating engine-wasm/pkg (@nanobpm/engine-wasm) via wasm-pack (lean + read-model)..."; \
		echo "  -> lean  (pkg/lean)"; \
		cd "$(PROJECT_ROOT)/engine-wasm"; \
		wasm-pack build --target web --release --no-pack --out-dir pkg/lean --out-name nanobpmn_engine; \
		rm -f "$(PROJECT_ROOT)/engine-wasm/pkg/lean/.gitignore"; \
		$(WASM_PACK_CACHE_VERIFY); \
		echo "  -> read-model (pkg/readmodel, --features read-model)"; \
		$(WASM_READ_MODEL_ENV) wasm-pack build --target web --release --no-pack --out-dir pkg/readmodel --out-name nanobpmn_engine -- --features read-model; \
		rm -f "$(PROJECT_ROOT)/engine-wasm/pkg/readmodel/.gitignore"; \
		$(WASM_PACK_CACHE_VERIFY); \
		echo "  -> use-after-free DX guard (scripts/inject-free-guard.mjs)"; \
		node "$(PROJECT_ROOT)/engine-wasm/scripts/inject-free-guard.mjs" "$(PROJECT_ROOT)/engine-wasm/pkg/lean/nanobpmn_engine.js" "$(PROJECT_ROOT)/engine-wasm/pkg/readmodel/nanobpmn_engine.js"; \
		echo "  -> stamp package.json + build-info.json (version derived from server/Cargo.toml, #1871)"; \
		node "$(PROJECT_ROOT)/engine-wasm/scripts/stamp-pkg.mjs" "$(PROJECT_ROOT)" "$(PROJECT_ROOT)/engine-wasm/pkg"; \
		cp "$(PROJECT_ROOT)/engine-wasm/README.md" "$(PROJECT_ROOT)/engine-wasm/pkg/README.md"; \
		echo "  -> readmodel-types (pkg/readmodel-types, derived DTO types)"; \
		mkdir -p "$(PROJECT_ROOT)/engine-wasm/pkg/readmodel-types"; \
		cp "$(PROJECT_ROOT)/engine-wasm/readmodel-types/types.gen.ts" "$(PROJECT_ROOT)/engine-wasm/pkg/readmodel-types/types.gen.d.ts"; \
		cp "$(PROJECT_ROOT)/engine-wasm/readmodel-types/index.d.ts" "$(PROJECT_ROOT)/engine-wasm/pkg/readmodel-types/index.d.ts"; \
		cp "$(PROJECT_ROOT)/engine-wasm/readmodel-types/index.js" "$(PROJECT_ROOT)/engine-wasm/pkg/readmodel-types/index.js"; \
	else \
		echo "error: wasm-pack not found. engine-wasm/pkg is a build output (not committed, #668); install it with 'make install-wasm-pack' and re-run 'make console-wasm'." >&2; \
		exit 1; \
	fi

.PHONY: install-wasm-pack
install-wasm-pack: ## Install the pinned wasm-pack (WASM_PACK_VERSION) that `make console-wasm` needs. No-op when that version is already installed.
	@if [ "$$(wasm-pack --version 2>/dev/null)" = "wasm-pack $(WASM_PACK_VERSION)" ]; then \
		echo "wasm-pack $(WASM_PACK_VERSION) already installed"; \
	else \
		cargo install wasm-pack --version $(WASM_PACK_VERSION) --locked; \
	fi

.PHONY: print-wasm-pack-version
print-wasm-pack-version: ## Print the pinned wasm-pack version (used by .github/actions/engine-wasm-pkg to key its cache)
	@echo $(WASM_PACK_VERSION)

# The read-model variant compiles a trimmed SQLite C amalgamation (via the `cc`
# crate + read-model/build.rs) to wasm32, which needs an LLVM clang with a wasm
# backend (Apple clang / GCC have none). The CC_/AR_wasm32_unknown_unknown knobs
# the `cc` crate reads are derived from ONE definition, scripts/wasm-cc-env.sh,
# shared by this dist build, `engine-wasm-check-read-model`, the wasm32 Clippy
# entries of the clippy matrix (`"wasmCc": true`) and CI (#1368). An exported
# CC_/AR_wasm32_unknown_unknown wins; empty when no toolchain is found.
# The read-model variant searches through the shared nanobpmn-search crate,
# which depends on the MODELS-ONLY build of the git-ignored generated/ REST crate
# (#1883). Generate it when absent OR STALE — any codegen input (spec, spec
# patches, generator config, generate/preprocess/postprocess scripts) newer than
# generated/Cargo.toml — so a checkout generated before a generator change is
# refreshed, never trusted on mere existence (needs Java + uv, like
# `make generate`). A phony recipe step, not a file prerequisite, so it works
# from a spaced path. Cargo resolves optional path deps even with the feature
# off, so EVERY engine-wasm cargo invocation runs this first.
WASM_REST_CODEGEN = m="$(PROJECT_ROOT)/generated/Cargo.toml"; \
	stale=$$(find "$(PROJECT_ROOT)/spec" "$(PROJECT_ROOT)/spec-patches" \
		"$(PROJECT_ROOT)/openapi-generator-config.yaml" "$(PROJECT_ROOT)/scripts/generate.sh" \
		"$(PROJECT_ROOT)/scripts/preprocess-spec.py" "$(PROJECT_ROOT)/scripts/postprocess-generated.py" \
		"$(PROJECT_ROOT)/scripts/lib-openapi-generator.sh" \
		-newer "$$m" -print 2>/dev/null | head -n 1); \
	if [ ! -f "$$m" ] || [ -n "$$stale" ]; then \
		"$(PROJECT_ROOT)/scripts/generate.sh"; \
	fi

WASM_READ_MODEL_ENV = $(shell "$(PROJECT_ROOT)/scripts/wasm-cc-env.sh")

.PHONY: console
console: release ## Alias for `release` (the self-contained single-node distribution)

.PHONY: console-dev
console-dev: ## Run the console frontend dev server (Vite); proxies /console/api to a gateway on :8080
	cd "$(CONSOLE_DIR)" && npm run dev

.PHONY: run
run: $(STUB_IMPLS) $(RESPONSE_CONTRACT) ## Run the stub server (PORT overrides the default 8080)
	cd "$(PROJECT_ROOT)/server" && cargo run

.PHONY: server-test
server-test: $(GENERATED_DIR)/Cargo.toml $(STUB_IMPLS) $(RESPONSE_CONTRACT) ## Test the stub server (incl. journal-replay e2e tests)
	cd "$(PROJECT_ROOT)/server" && cargo test --workspace

.PHONY: server-test-release
server-test-release: $(GENERATED_DIR)/Cargo.toml $(CONSOLE_GENERATED_DIR)/Cargo.toml $(STUB_IMPLS) $(RESPONSE_CONTRACT) ## Test the stub server with release optimizations (uses the release-test profile to avoid the panic=abort double-compile)
	cd "$(PROJECT_ROOT)/server" && cargo test --workspace --profile release-test --features nanobpm-gateway-rest-server/console

.PHONY: engine-build
engine-build: ## Build the embeddable BPMN engine-core crate (no Docker, no codegen)
	cd "$(ENGINE_DIR)" && cargo build

.PHONY: engine-test
engine-test: ## Test the engine-core crate (unit + integration + doctests)
	cd "$(ENGINE_DIR)" && cargo test

.PHONY: parity-coverage-nano
parity-coverage-nano: ## Measure engine-core parity-corpus region coverage and enforce the ratchet floor (formal/parity/coverage/baseline.json), exactly as the `parity-coverage (nano llvm-cov)` CI job does. Needs cargo-llvm-cov + llvm-tools-preview. Run it on any engine-core change: new engine code without a parity scenario drops the ratio.
	formal/parity/coverage/nano-coverage.sh "$(CURDIR)/target/parity-coverage/nano-llvm-cov.json" ci
	node formal/parity/coverage/report.mjs --nano "$(CURDIR)/target/parity-coverage/nano-llvm-cov.json" --out "$(CURDIR)/target/parity-coverage/nano-coverage-report.json" --check

.PHONY: engine-wasm
engine-wasm: ## Build engine-core for wasm32 (portability check; needs the wasm32 target)
	cd "$(ENGINE_DIR)" && cargo build --target wasm32-unknown-unknown

.PHONY: engine-wasm-ffi
engine-wasm-ffi: ## Build the FFI cdylib for wasm32 and verify its exports (needs the wasm32 target + node)
	cd "$(ENGINE_DIR)" && cargo build --release --features ffi --target wasm32-unknown-unknown
	node "$(ENGINE_DIR)/scripts/verify-wasm-ffi.mjs"

.PHONY: engine-wasm-ffi-dist
engine-wasm-ffi-dist: engine-wasm-ffi ## Emit the release FFI wasm + manifest into dist/engine-wasm-ffi/ (needs wasm-opt/binaryen). Deliberately independent of the browser package engine-wasm/pkg: the nano-bernd release workflows run this without wasm-pack (the browser-package probes, e.g. engine-wasm-agent-instance-e2e, run in CI against the package built once from the PR source).
	node "$(ENGINE_DIR)/scripts/emit-dist.mjs"

.PHONY: engine-wasm-agent-instance-e2e
engine-wasm-agent-instance-e2e: console-wasm ## Run the AgentInstance/AgentHistory end-to-end probe against the engine-wasm/pkg read-model TestEngine (built from source by console-wasm) (needs node). Guards the AgentInstance driver + read methods on the exported wasm surface and their REST parity (status/producedAt/object shapes).
	cd "$(WASM_DIR)/tests/agent-instance-e2e" && npm install && npm test

.PHONY: engine-wasm-event-subprocess-e2e
engine-wasm-event-subprocess-e2e: console-wasm ## Run the event sub-process end-to-end probe (#1616) against engine-wasm/pkg (lean + read-model TestEngine, built from source by console-wasm) (needs node). Guards non-interrupting timer + interrupting message ESP execution on the shipped wasm surface.
	cd "$(WASM_DIR)/tests/event-subprocess-e2e" && npm install && npm test

.PHONY: engine-wasm-check
engine-wasm-check: ## Type-check the console wasm-bindgen crate for wasm32 (guards the `make release` console-wasm build; needs the wasm32 target, and Java + uv to generate the REST models crate when absent/stale)
	@$(WASM_REST_CODEGEN)
	cd "$(WASM_DIR)" && cargo check --target wasm32-unknown-unknown

.PHONY: engine-wasm-check-read-model
engine-wasm-check-read-model: ## Type-check engine-wasm with the off-by-default `read-model` feature for wasm32. Compiles a trimmed SQLite C amalgamation, so it needs the wasm32 target AND an LLVM clang with a wasm backend (Apple/GCC clang have none): point CC_wasm32_unknown_unknown/AR_wasm32_unknown_unknown at llvm clang/llvm-ar (e.g. Homebrew LLVM on macOS, the distro `llvm`/`clang` on CI).
	@$(WASM_REST_CODEGEN)
	cd "$(WASM_DIR)" && $(WASM_READ_MODEL_ENV) cargo check --features read-model --target wasm32-unknown-unknown

.PHONY: clippy-matrix
clippy-matrix: ## Run every Clippy (-D warnings) permutation that gates the #1357 unwrap/expect denies — the single source of truth is scripts/clippy-matrix.json (CI runs the same runner per job). Narrow with JOB=<ci-job> or ID=<entry-id>; list with `node scripts/clippy-matrix.mjs list`. Server entries need `make generate` + a console/dist stub; wasm32 read-model entries need LLVM clang (scripts/wasm-cc-env.sh).
	node "$(PROJECT_ROOT)/scripts/clippy-matrix.mjs" run $(if $(JOB),--job $(JOB)) $(if $(ID),--id $(ID))

.PHONY: clippy-matrix-guard
clippy-matrix-guard: ## Coverage guard: fail if a production crate, cargo feature or #[cfg] predicate is compiled by no clippy-matrix entry, or ci.yml drifts from the matrix (runs in the required engine-wasm-ffi-dist job)
	node --test "$(PROJECT_ROOT)/scripts/clippy-matrix.test.mjs"

.PHONY: release-tags
release-tags: ## Cut release tags for every train whose version is bumped but untagged (dry run; PUSH=1 to tag origin/main HEAD and push). One tag per push + confirms each release workflow started — see RELEASE.md.
	@case "$(PUSH)" in ""|1) ;; *) echo "PUSH must be 1 (push) or unset (dry run), got '$(PUSH)'" >&2; exit 1;; esac
	node "$(PROJECT_ROOT)/scripts/release-tags.mjs" $(if $(filter 1,$(PUSH)),--push)

.PHONY: processos-build
processos-build: ## Build ProcessOS, the separate optimization-plane server (Stage T1: Insights)
	cd processos && cargo build

.PHONY: processos-build-release
processos-build-release: ## Build ProcessOS in release (opt-level=s, lto) -> processos/target/release/processos
	cd processos && cargo build --release

.PHONY: processos-test
processos-test: ## Test the ProcessOS crate
	cd processos && cargo test

.PHONY: processos-run
processos-run: ## Run ProcessOS (PROCESSOS_PORT=8090, NANO_BASE_URL=http://localhost:8080)
	cd processos && cargo run

.PHONY: fmt
fmt: ## Format every hand-written crate with the pinned nightly rustfmt (see FMT_TOOLCHAIN)
	@./scripts/with-fmt-stubs.sh sh -c 'for d in $(FMT_CRATES); do \
		d="$$(printf %s "$$d" | tr "~" " ")"; \
		echo "fmt $$d"; \
out=$$(cd "$$d" && rustup run $(FMT_TOOLCHAIN) cargo fmt 2>&1); rc=$$?; \
		[ -z "$$out" ] || printf "%s\n" "$$out"; \
		if printf %s "$$out" | grep -q "only available in nightly"; then \
			echo "error: rustfmt ran as STABLE, not $(FMT_TOOLCHAIN) (cargo-fmt shim mis-resolved); see AGENTS.md Formatting" >&2; exit 1; fi; \
		[ $$rc -eq 0 ] || exit 1; \
	done'

.PHONY: fmt-check
fmt-check: ## Verify formatting with the pinned nightly rustfmt (CI gate; fails on drift)
	@./scripts/with-fmt-stubs.sh sh -c 'for d in $(FMT_CRATES); do \
		d="$$(printf %s "$$d" | tr "~" " ")"; \
		echo "fmt-check $$d"; \
out=$$(cd "$$d" && rustup run $(FMT_TOOLCHAIN) cargo fmt -- --check 2>&1); rc=$$?; \
		[ -z "$$out" ] || printf "%s\n" "$$out"; \
		if printf %s "$$out" | grep -q "only available in nightly"; then \
			echo "error: rustfmt ran as STABLE, not $(FMT_TOOLCHAIN) (cargo-fmt shim mis-resolved); see AGENTS.md Formatting" >&2; exit 1; fi; \
		[ $$rc -eq 0 ] || exit 1; \
	done'

.PHONY: console-fmt
console-fmt: ## Format the web console TypeScript/CSS with Prettier (console/)
	cd "$(CONSOLE_DIR)" && npm run format

.PHONY: console-fmt-check
console-fmt-check: ## Verify console Prettier formatting (CI gate; fails on drift)
	cd "$(CONSOLE_DIR)" && npm run format:check

.PHONY: install-hooks
install-hooks: ## Activate the tracked git hooks (.githooks) — adds a pre-push rustfmt gate
	git config core.hooksPath .githooks
	@chmod +x .githooks/* 2>/dev/null || true
	@echo "git hooks installed: core.hooksPath -> .githooks (pre-push runs 'make fmt-check')"

.PHONY: clippy
clippy: $(GENERATED_DIR)/Cargo.toml ## Lint the generated crate, then every production crate permutation via the clippy matrix (scripts/clippy-matrix.json)
	cd "$(GENERATED_DIR)" && cargo clippy
	$(MAKE) clippy-matrix

.PHONY: clean
clean: ## Remove all generated artifacts
	rm -rf "$(PROJECT_ROOT)/build" "$(GENERATED_DIR)" "$(STUB_IMPLS)" "$(RESPONSE_CONTRACT)" "$(PROJECT_ROOT)/server/target" "$(ENGINE_DIR)/target"

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'
