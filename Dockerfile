# SPDX-FileCopyrightText: 2026 TOSSI Foundation
#
# SPDX-License-Identifier: Apache-2.0
#
# Image layout follows the TossiCore network function images (omec-project/amf/Dockerfile):
# the same digest-pinned Go builder and Alpine runtime, OCI labels, the binary in
# /usr/local/bin, no ENTRYPOINT (the Helm chart runs "nwdaf -cfg <file>").
#
# Build with "make docker-build". It prepares two inputs on the host first, so the
# build itself needs no network access:
#   - the Go types generated from the pinned, checksum-verified 3GPP YAMLs (make generate);
#   - vendored Go modules (go mod vendor), as the TossiCore Makefiles do.
# The 3GPP YAMLs themselves are excluded from the build context (.dockerignore).

FROM golang:1.27.4-bookworm@sha256:4fa7c968ba93f1635670522dbb01a2c78150443e1385746924566079f36570ea AS builder

WORKDIR $GOPATH/src/nwdaf
COPY . .
ARG MAKEFLAGS
# GOTOOLCHAIN=local: never download another Go toolchain; GOFLAGS=-mod=vendor and
# GOPROXY=off: build only from the vendored modules.
RUN test -f internal/models/gen/models.gen.go || { echo "generated 3GPP types missing: run 'make docker-build'" >&2; exit 1; } && \
    test -d vendor || { echo "vendor/ missing: run 'make docker-build'" >&2; exit 1; } && \
    GOTOOLCHAIN=local GOFLAGS=-mod=vendor GOPROXY=off make binary

FROM alpine:3.24@sha256:294b683cb724975bec92580e1e685676bd4b50bda910ddb8c51d4cabeaec77e6 AS nwdaf

# Build arguments for dynamic labels
ARG VERSION=dev
ARG VCS_URL=unknown
ARG VCS_REF=unknown
ARG BUILD_DATE=unknown
ARG VENDOR=unknown

LABEL org.opencontainers.image.source="${VCS_URL}" \
    org.opencontainers.image.version="${VERSION}" \
    org.opencontainers.image.created="${BUILD_DATE}" \
    org.opencontainers.image.revision="${VCS_REF}" \
    org.opencontainers.image.url="${VCS_URL}" \
    org.opencontainers.image.title="nwdaf" \
    org.opencontainers.image.description="Network Data Analytics Function (NWDAF) for TossiCore" \
    org.opencontainers.image.vendor="${VENDOR}" \
    org.opencontainers.image.licenses="Apache-2.0"

ARG DEBUG_TOOLS

# No package is installed by default: the chart's run script uses /bin/sh (busybox), so
# bash is not needed, and the default image depends only on the
# digest-pinned base. Debug tools only on request; their versions are not pinned
# (hadolint DL3018): Alpine removes superseded versions from a release branch, so a pin
# would make later rebuilds fail.
# The non-root user matches the chart's podSecurityContext (UID/GID 1000).
# hadolint ignore=DL3018
RUN if [ "$DEBUG_TOOLS" = "true" ]; then \
        apk add --no-cache vim nano strace net-tools curl netcat-openbsd bind-tools; \
    fi && \
    addgroup -S -g 1000 nwdaf && \
    adduser -S -D -H -u 1000 -G nwdaf -h /tmp -s /sbin/nologin nwdaf

# Copy executable
COPY --from=builder /go/src/nwdaf/bin/nwdaf /usr/local/bin/nwdaf

USER 1000:1000
