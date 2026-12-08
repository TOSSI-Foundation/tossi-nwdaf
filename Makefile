# SPDX-FileCopyrightText: 2026 TOSSI Foundation
#
# SPDX-License-Identifier: Apache-2.0
#
# Targets follow the TossiCore NF Makefiles (e.g. omec-project/amf), plus the
# 3GPP API fetch / code-generation / contract-test targets this NF needs.

PROJECT_NAME             := nwdaf
VERSION                  ?= $(shell cat ./VERSION 2>/dev/null || echo "dev")

## Docker configuration (same variables as the TossiCore NF Makefiles)
DOCKER_REGISTRY          ?=
DOCKER_REPOSITORY        ?=
DOCKER_TAG               ?= $(VERSION)
DOCKER_IMAGE_PREFIX      ?= 5gc-
DOCKER_IMAGENAME         := $(DOCKER_REGISTRY)$(DOCKER_REPOSITORY)$(DOCKER_IMAGE_PREFIX)$(PROJECT_NAME):$(DOCKER_TAG)
DOCKER_BUILDKIT          ?= 1
DEBUG_TOOLS              ?= false
DOCKER_BUILD_ARGS        ?= --build-arg DEBUG_TOOLS=$(DEBUG_TOOLS)
DOCKER_PULL              ?= --pull
DOCKER_LABEL_VCS_URL     ?= $(shell git remote get-url origin 2>/dev/null || echo "unknown")
DOCKER_LABEL_VCS_REF     ?= $(shell git rev-parse --verify -q HEAD 2>/dev/null || echo "unknown")
# Set BUILD_DATE (e.g. from the commit time) for a reproducible image label.
DOCKER_LABEL_BUILD_DATE  ?= $(shell date -u "+%Y-%m-%dT%H:%M:%SZ")

## Build configuration
BINARY_NAME              := $(PROJECT_NAME)
GO_PACKAGES              ?= ./...
BIN_DIR                  := bin
COVERAGE_DIR             := .coverage
GO_LDFLAGS               := -X main.version=$(VERSION)
# -trimpath and -buildvcs=false make the binary independent of the build directory and of
# VCS state, so the same sources give the same binary on a workstation and in the image.
GO_BUILD_FLAGS           := -trimpath -buildvcs=false

## 3GPP APIs (fetched, never committed)
API_DIR                  := api/3gpp/rel-18
API_YAML_DIR             := $(API_DIR)/yaml
API_STAMP                := $(API_YAML_DIR)/.verified

.DEFAULT_GOAL := help

help: ## Show this help message
	@echo "Available targets:"
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z0-9_-]+:.*##/ {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

## ---- 3GPP API material ----------------------------------------------------

fetch-apis: $(API_STAMP) ## Fetch the pinned Rel-18 3GPP YAMLs and verify their SHA-256

$(API_STAMP): $(API_DIR)/manifest.sha256 scripts/fetch-3gpp-apis.sh
	scripts/fetch-3gpp-apis.sh

verify-apis: ## Re-verify the fetched YAMLs against the manifest
	cd $(API_YAML_DIR) && sha256sum -c --quiet ../manifest.sha256

## ---- Code generation ------------------------------------------------------

generate: fetch-apis ## Bundle the selected 3GPP schemas and generate Go types (build artifact)
	go generate ./internal/models/...

sdcore-fixtures: ## Regenerate test/fixtures/sdcore from omec-project/openapi v2.2.5 models
	go -C test/fixtures/sdcore/generator run . ..

## ---- Build ----------------------------------------------------------------

build: $(BIN_DIR)/$(BINARY_NAME) ## Build the nwdaf binary

all: build ## Build everything

$(BIN_DIR)/$(BINARY_NAME): generate | $(BIN_DIR)
	CGO_ENABLED=0 go build $(GO_BUILD_FLAGS) -ldflags "$(GO_LDFLAGS)" -o $@ .

binary: | $(BIN_DIR) ## Compile bin/nwdaf from the tree as is, without code generation (used in the image build)
	CGO_ENABLED=0 go build $(GO_BUILD_FLAGS) -ldflags "$(GO_LDFLAGS)" -o $(BIN_DIR)/$(BINARY_NAME) .

$(BIN_DIR):
	@mkdir -p $(BIN_DIR)

## ---- Container image -----------------------------------------------------
# Needs Docker. The image build itself runs offline: the generated 3GPP types and the
# vendored modules are prepared here first, as the TossiCore Makefiles vendor modules.

docker-build: generate ## Build the container image $(DOCKER_IMAGENAME)
	@echo "Building Docker image: $(DOCKER_IMAGENAME)"
	@go mod vendor
	@DOCKER_BUILDKIT=$(DOCKER_BUILDKIT) docker build $(DOCKER_PULL) $(DOCKER_BUILD_ARGS) \
		--build-arg VERSION="$(VERSION)" \
		--build-arg VCS_URL="$(DOCKER_LABEL_VCS_URL)" \
		--build-arg VCS_REF="$(DOCKER_LABEL_VCS_REF)" \
		--build-arg BUILD_DATE="$(DOCKER_LABEL_BUILD_DATE)" \
		--tag $(DOCKER_IMAGENAME) \
		. ; status=$$?; rm -rf vendor; exit $$status

docker-push: ## Push the container image to the registry
	@echo "Pushing Docker image: $(DOCKER_IMAGENAME)"
	@docker push $(DOCKER_IMAGENAME)

docker-clean: ## Remove the local container image
	@docker rmi $(DOCKER_IMAGENAME) 2>/dev/null || true

hadolint: ## Lint the Dockerfile
	hadolint Dockerfile

## ---- Tests ----------------------------------------------------------------

$(COVERAGE_DIR):
	@mkdir -p $(COVERAGE_DIR)

# Test categories:
#   unit         in-process, no network listener, no 3GPP files
#   contract     in-process, checks wire formats against the fetched 3GPP YAMLs and TossiCore bodies
#   fake-peer    loopback HTTP against in-process fake peers (fake NRF); NOT TossiCore interop
#   integration  real loopback listeners, TLS and the built binary (build tag "integration")
UNIT_PACKAGES = $(shell go list ./... | grep -v '/test/')

test: unit-test contract-test fake-peer-test ## Run unit, contract and fake-peer tests (race detector on)

unit-test: generate | $(COVERAGE_DIR) ## Run unit tests with the race detector and coverage
	go test -race -failfast -coverprofile=$(COVERAGE_DIR)/coverage-unit.txt -covermode=atomic $(UNIT_PACKAGES)
	go -C tools test -race ./...

contract-test: generate ## Run contract tests (3GPP schemas, TossiCore compatibility)
	go test -race -count=1 ./test/contract/... ./test/sdcorecompat/...

fake-peer-test: generate ## Run tests against in-process fake peers (fake NRF); not TossiCore interop
	go test -race -count=1 ./test/fakepeer/...

integration-test: generate ## Run integration tests (loopback listeners, TLS, binary; no external services)
	go test -race -count=1 -tags integration ./test/integration/...

# The MongoDB store against throw-away user-level mongod processes on 127.0.0.1, with data in
# a temporary directory (never a shared replica set). Needs mongod in PATH or NWDAF_TEST_MONGOD.
# The failover and recovery tests (failover_ and recovery_mongo_test.go) take about 25 minutes.
# MTLF_PY: the Python the MTLF tests run with, with mtlf/requirements.txt and pytest installed
# (default build/mtlf-venv: python3 -m venv build/mtlf-venv, then pip install from that venv).
MTLF_PY ?= $(CURDIR)/build/mtlf-venv/bin/python

mtlf-test: ## Run the MTLF (Python) tests (the golden files are checked by the Go tests, not regenerated)
	cd mtlf && $(MTLF_PY) -m pytest -p no:cacheprovider tests

mtlf-interop-test: generate ## Run the MLModelMonitor procedure between the NWDAF service and the real MTLF consumer (needs MTLF_PY)
	MTLF_PY=$(MTLF_PY) go test -race -count=1 -v -timeout 5m -tags 'integration mtlfinterop' -run MTLFMonitorInterop ./test/integration/

mongo-test: generate ## Run the MongoDB store tests against a temporary local replica set
	go test -race -count=1 -timeout 60m -tags mongo ./internal/store/mongo/... ./test/mongoinit/...

# Interoperability with the real TossiCore NRF image (ghcr.io/omec-project/5gc-nrf:rel-3.1.2,
# pinned by digest in scripts/realnrf.sh), run on 127.0.0.1 with its own throw-away replica
# set. Needs sudo docker, mongod, mongosh, and the image in the local Docker store; nothing is
# pulled and no cluster is touched. Includes the NRF status-subscription tests (orphan
# subscriptions, discovery-only mode; about 15 min); set NWDAF_REALNRF_OUT_DIR=<dir> to keep
# their raw mongosh dumps and NWDAF process logs.
REALNRF_ENV = NWDAF_REAL_NRF=http://127.0.0.1:29610 NWDAF_REAL_NRF_MONGO='mongodb://127.0.0.1:27317/?replicaSet=rsnrf'
realnrf-test: generate ## Run the NRF interoperability tests against the real TossiCore NRF image on loopback
	scripts/realnrf.sh start
	$(REALNRF_ENV) go test -race -count=1 -v -timeout 40m -tags 'integration realnrf' -run RealNRF ./test/integration/; \
		status=$$?; scripts/realnrf.sh stop; exit $$status

# Compose suite: test/compose/compose.yaml with the real TossiCore NRF image, the
# TossiCore AMF and SMF images with the Event Exposure changes, MongoDB and the NWDAF image, all in
# the local Docker store (nothing is pulled). Set COMPOSE_AMF_IMAGE, COMPOSE_SMF_IMAGE and
# COMPOSE_NWDAF_IMAGE; COMPOSE_LOG_DIR keeps the container logs (default build/compose-logs).
COMPOSE_ENV = NWDAF_COMPOSE_NRF=http://127.0.0.1:29710 NWDAF_COMPOSE_METRICS=http://127.0.0.1:29789 \
	NWDAF_COMPOSE_SMF=http://127.0.0.1:29702 NWDAF_COMPOSE_MONGO='mongodb://127.0.0.1:27417/?directConnection=true'
compose-test: generate ## Run the compose suite (needs sudo docker and the COMPOSE_*_IMAGE images)
	scripts/compose.sh up || { scripts/compose.sh down; exit 1; }
	$(COMPOSE_ENV) go test -count=1 -v -timeout 30m -tags 'integration compose' -run '^TestCompose$$' ./test/integration/; \
		status=$$?; scripts/compose.sh down; exit $$status

sdcore-decode-test: generate ## Decode the NWDAF's NRF requests with the TossiCore NRF's own model library
	cd test/sdcoredecode && go test -count=1 ./...

## ---- Code quality -----------------------------------------------------------

fmt: ## Format Go code
	go fmt $(GO_PACKAGES)

lint: generate ## Run golangci-lint (scripts/install-tools.sh version)
	golangci-lint run --build-tags integration,mongo,realnrf,compose,mtlfinterop $(GO_PACKAGES)
	cd tools && golangci-lint run --config ../.golangci.yml ./...
	cd test/fixtures/sdcore/generator && golangci-lint run --config ../../../../.golangci.yml ./...
	cd test/sdcoredecode && golangci-lint run --config ../../.golangci.yml ./...

check-reuse: ## Check REUSE / SPDX compliance
	reuse lint

check: fmt lint hadolint check-reuse ## fmt + lint + hadolint + REUSE

## ---- Housekeeping -----------------------------------------------------------

clean: ## Remove build output, fetched YAMLs and generated code
	rm -rf $(BIN_DIR) $(COVERAGE_DIR) $(API_YAML_DIR) build vendor
	rm -f internal/models/gen/*.gen.go

print-version: ## Print the version
	@echo $(VERSION)

env: ## Show build environment
	@echo "VERSION=$(VERSION)"
	@echo "DOCKER_IMAGENAME=$(DOCKER_IMAGENAME)"
	@go version

.PHONY: binary docker-build docker-push docker-clean hadolint sdcore-fixtures help fetch-apis verify-apis generate build all test unit-test contract-test fake-peer-test integration-test mongo-test realnrf-test mtlf-test mtlf-interop-test compose-test sdcore-decode-test fmt lint check-reuse check clean print-version env
