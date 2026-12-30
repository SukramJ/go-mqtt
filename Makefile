# SPDX-License-Identifier: MIT
# Copyright (C) 2026 The go-mqtt Authors.
#
# go-mqtt — developer Makefile
#
# Tabs are required by GNU make. The whitespace rules below pin sane
# shell behaviour so a failing recipe step actually aborts the target
# instead of silently moving on.

SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

GO            ?= go
GOFUMPT       ?= gofumpt
GOIMPORTS     ?= goimports
GOLANGCI_LINT ?= golangci-lint
GOVULNCHECK   ?= govulncheck

MODULE := sukramj.dev/go-mqtt

.PHONY: help
help: ## show this help
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# Tool versions, pinned to match .github/workflows/ci.yml. A local gate is
# only usable if it reports what CI reports, so the two lists must be bumped
# together — raise both, run `make check`, and fix or justify whatever the
# new release finds in the same change.
#
# gofumpt is the sharpest case: it is a formatter, so an upstream release
# rewraps untouched code. On @latest that turns CI red on a diff that did
# not cause it, and leaves a developer's clean local run meaningless.
#
# govulncheck is pinned for the same reason (CI's vuln job installs this
# version and runs `make vuln`). Pinning the binary does not
# freeze the answer it gives — the vulnerability database is resolved at run
# time, so a new advisory still turns the gate red without a commit here.
#
# The goimports command serves `make fmt` only; the import order is checked
# by golangci-lint, which has goimports built in (.golangci.yaml). It is
# pinned like the rest.
GOFUMPT_VERSION       ?= v0.12.0
GOLANGCI_LINT_VERSION ?= v2.16.0
GOVULNCHECK_VERSION   ?= v1.11.0
GOIMPORTS_VERSION     ?= v0.39.0

.PHONY: setup
setup: hooks ## install developer tooling (gofumpt, goimports, golangci-lint, govulncheck) + git hooks
	$(GO) install mvdan.cc/gofumpt@$(GOFUMPT_VERSION)
	$(GO) install golang.org/x/tools/cmd/goimports@$(GOIMPORTS_VERSION)
	$(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	$(GO) install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

.PHONY: hooks
hooks: ## point git at the tracked hooks in .githooks/ (blocks direct commits on main)
	@git config core.hooksPath .githooks
	@echo "git core.hooksPath -> .githooks (direct commits on main/master are now blocked)"

.PHONY: test
test: ## run the full test suite with race detector
	CGO_ENABLED=1 $(GO) test -race -count=1 -timeout=120s ./...

.PHONY: test-cover
test-cover: ## run tests + coverage report
	CGO_ENABLED=1 $(GO) test -race -count=1 -covermode=atomic -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -20

.PHONY: vet
vet: ## run go vet
	$(GO) vet ./...

.PHONY: fmt
fmt: ## format with gofumpt + goimports (writes in place)
	$(GOFUMPT) -w .
	$(GOIMPORTS) -w -local $(MODULE) .

.PHONY: fmt-check
fmt-check: ## fail when sources are not gofumpt-clean
	@diff=$$($(GOFUMPT) -l .); \
	if [ -n "$$diff" ]; then \
	  echo "gofumpt would rewrite:"; echo "$$diff"; exit 1; \
	fi

.PHONY: lint
lint: ## run golangci-lint
	$(GOLANGCI_LINT) run ./...

.PHONY: vuln
vuln: ## scan dependencies + reachable code for known vulnerabilities (govulncheck)
	$(GOVULNCHECK) ./...

.PHONY: tidy
tidy: ## sync go.mod / go.sum
	$(GO) mod tidy

.PHONY: check
check: vet fmt-check lint test ## the pre-commit / pre-push gate

FUZZTIME ?= 5m
COVER_MIN ?= 90

# fuzz-run walks every package that has a Fuzz target and runs each target
# for FUZZ_FOR, except the targets named in FUZZ_EXCLUDE. It stops at the
# first failing target (set -e; a plain for loop reports only the last
# target's status) and fails when no target runs, so a moved or renamed
# fuzz file cannot turn the gate into a no-op.
FUZZ_FOR ?= 10s
FUZZ_EXCLUDE ?=
# Go minimises each new interesting input for up to 60 s by default, and the
# exec counter stands still meanwhile; a target that finds coverage often
# (FuzzTopicMatch) then fuzzes for a fraction of FUZZ_FOR.
FUZZ_MINIMIZE ?= 5s

# The two socket-backed client targets open a real TCP connection per
# execution and fail on wall-clock bounds, so a scheduling stall on a
# shared runner reads as a crasher. The required fuzz-smoke gate runs the
# in-process targets only; `make fuzz` runs all of them.
FUZZ_SOCKET_TARGETS := FuzzClientBrokerStream FuzzClientConnack

.PHONY: fuzz-run
fuzz-run:
	@set -e; n=0; \
	for pkg in $$($(GO) list ./...); do \
	  list=$$($(GO) test "$$pkg" -list '^Fuzz'); \
	  for fn in $$(printf '%s\n' "$$list" | grep '^Fuzz' || true); do \
	    case " $(FUZZ_EXCLUDE) " in *" $$fn "*) echo "== fuzz: skip $$pkg $$fn (FUZZ_EXCLUDE) =="; continue;; esac; \
	    n=$$((n+1)); \
	    echo "== fuzz: $$pkg $$fn (fuzztime=$(FUZZ_FOR)) =="; \
	    $(GO) test "$$pkg" -run '^$$' -fuzz "^$$fn$$" -fuzztime=$(FUZZ_FOR) -fuzzminimizetime=$(FUZZ_MINIMIZE); \
	  done; \
	done; \
	if [ "$$n" -eq 0 ]; then echo "fuzz: no Fuzz targets ran" >&2; exit 1; fi; \
	echo "fuzz: $$n targets passed"

.PHONY: fuzz-smoke
fuzz-smoke: ## run every in-process Fuzz target for 10s each (CI smoke gate; socket targets only in `make fuzz`)
	@$(MAKE) --no-print-directory fuzz-run FUZZ_FOR=10s FUZZ_EXCLUDE="$(FUZZ_SOCKET_TARGETS)"

.PHONY: fuzz
fuzz: ## run every Fuzz target of every package for FUZZTIME (default 5m)
	@$(MAKE) --no-print-directory fuzz-run FUZZ_FOR=$(FUZZTIME) FUZZ_EXCLUDE=

.PHONY: cover-check
cover-check: ## per-package coverage gate (COVER_MIN percent, default 90); NOT part of `check`; the tests alone of e2e and script have no code to cover
	@status=0; \
	for pkg in $$($(GO) list ./... | grep -vE '/(e2e|script/)'); do \
	  profile=$$(mktemp); \
	  log=$$(mktemp); \
	  if ! CGO_ENABLED=1 $(GO) test -race -covermode=atomic -coverprofile="$$profile" "$$pkg" >"$$log" 2>&1; then \
	    echo "FAIL $$pkg (test failure)"; cat "$$log"; status=1; rm -f "$$profile" "$$log"; continue; \
	  fi; \
	  total=$$($(GO) tool cover -func="$$profile" | awk '/^total:/ {gsub("%","",$$3); print $$3}'); \
	  rm -f "$$profile" "$$log"; \
	  if awk -v t="$$total" -v m="$(COVER_MIN)" 'BEGIN{exit !(t+0>=m+0)}'; then \
	    echo "ok   $$pkg ($$total% >= $(COVER_MIN)%)"; \
	  else \
	    echo "FAIL $$pkg ($$total% < $(COVER_MIN)%)"; status=1; \
	  fi; \
	done; \
	exit $$status

# e2e broker images, pinned by the digest of the multi-arch image index
# (resolved 2026-11-29 with `docker buildx imagetools inspect <tag>`), so
# the required e2e check runs the image it was last green against. The tag
# stays for readability; docker uses the digest. Bump both by hand.
E2E_MOSQUITTO_IMAGE ?= eclipse-mosquitto:2@sha256:fa12172a051310efe5bcb7a6a11b77bd5faacb82cbacd7742aa758bf024fd8e4
E2E_EMQX_IMAGE      ?= emqx/emqx:5.8@sha256:a1e3d10fa1dcc8c94325b815a93b5b5974253a97cb36470b44e47d5d3ef9cd13

.PHONY: e2e-certs
e2e-certs: ## generate the e2e CA + server TLS cert (idempotent unless expired, expiring soon or not belonging together)
	$(GO) run ./e2e/gencert -out e2e/testdata/certs

.PHONY: e2e-up
e2e-up: e2e-certs ## start the e2e mosquitto + emqx docker containers
	docker rm -f gomqtt-e2e-mosquitto gomqtt-e2e-emqx >/dev/null 2>&1 || true
# Both files are disposable, gitignored test credentials, and both stay
# owner-only (0600, as e2e/gencert documents for the key). On Linux (CI)
# the bind mount preserves real ownership, so both containers run as the
# invoking user (--user): mosquitto then reads the host user's 0600 key
# and passwd, and the passwd is written as that user instead of root. A
# mosquitto started as non-root runs as that uid and skips its privilege
# drop. The chmod repairs a key left 0644 by an older recipe.
	chmod 0600 e2e/testdata/certs/server.key
	docker run --rm --user "$$(id -u):$$(id -g)" --entrypoint /bin/sh \
	  -v $(CURDIR)/e2e/testdata:/work $(E2E_MOSQUITTO_IMAGE) \
	  -c 'rm -f /work/passwd && mosquitto_passwd -b -c /work/passwd e2e e2epass && chmod 0600 /work/passwd'
# Ports are published on loopback only: the plain and TLS listeners are
# anonymous, and nothing outside this host needs to reach them.
	docker run -d --name gomqtt-e2e-mosquitto --user "$$(id -u):$$(id -g)" \
	  -p 127.0.0.1:1883:1883 -p 127.0.0.1:8883:8883 -p 127.0.0.1:1884:1884 \
	  -v $(CURDIR)/e2e/testdata:/mosquitto/config:ro \
	  $(E2E_MOSQUITTO_IMAGE)
	docker run -d --name gomqtt-e2e-emqx \
	  -p 127.0.0.1:2883:1883 \
	  $(E2E_EMQX_IMAGE)
# Block until both brokers actually accept MQTT connections. A TCP probe
# against the mapped host port is NOT a readiness signal: docker-proxy
# accepts on the host port the instant the container starts and resets
# the connection until the process inside listens — EMQX takes tens of
# seconds to boot in CI. The brokers' own log lines are the marker.
	@for i in $$(seq 1 120); do \
	  docker logs gomqtt-e2e-mosquitto 2>&1 | grep "mosquitto version .* running" >/dev/null && break; \
	  [ $$i -eq 120 ] && { echo "mosquitto not ready after 120s"; docker logs gomqtt-e2e-mosquitto; exit 1; }; \
	  sleep 1; \
	done; echo "mosquitto ready"
	@for i in $$(seq 1 120); do \
	  docker logs gomqtt-e2e-emqx 2>&1 | grep "is running now" >/dev/null && break; \
	  [ $$i -eq 120 ] && { echo "emqx not ready after 120s"; docker logs gomqtt-e2e-emqx; exit 1; }; \
	  sleep 1; \
	done; echo "emqx ready"

.PHONY: e2e-down
e2e-down: ## stop and remove the e2e docker containers
	docker rm -f gomqtt-e2e-mosquitto gomqtt-e2e-emqx >/dev/null 2>&1 || true

.PHONY: test-e2e
test-e2e: ## run ./e2e against the containers started by `make e2e-up` (a missing broker fails, MQTT_E2E_REQUIRE=1)
	MQTT_E2E_REQUIRE=1 \
	MQTT_E2E_MOSQUITTO=tcp://127.0.0.1:1883 \
	MQTT_E2E_MOSQUITTO_TLS=tls://127.0.0.1:8883 \
	MQTT_E2E_MOSQUITTO_AUTH=tcp://127.0.0.1:1884 \
	MQTT_E2E_EMQX=tcp://127.0.0.1:2883 \
	MQTT_E2E_CERTS_DIR=$(CURDIR)/e2e/testdata/certs \
	CGO_ENABLED=1 $(GO) test -race -count=1 -timeout=300s ./e2e/...

.PHONY: clean
clean: ## remove build artefacts and generated e2e assets (certs, passwd, coverage)
	rm -f coverage.out coverage.* *.coverprofile profile.cov
	rm -rf e2e/testdata/certs
	rm -f e2e/testdata/passwd

.PHONY: spectext-check
spectext-check: ## compare the tracked text with the MQTT standards, whose text files MQTT_SPEC_TEXT names
	@test -n "$$MQTT_SPEC_TEXT" || { echo "spectext-check: MQTT_SPEC_TEXT names no directory with the text of the standards: not compared"; exit 2; }
	$(GO) test -count=1 -v -run TestSpecificationText ./script/headercheck
