#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-License-Identifier: Apache-2.0
#
# Prepares the chart trees "make helm-check" validates, under WORK_DIR (default build/helm):
#
#   upstream/   sdcore-helm-charts at SDCORE_HELM_CHARTS_COMMIT, unmodified
#   patched/    the same commit with deploy/helm/patches/*.patch applied
#   onramp/     aether-onramp at AETHER_ONRAMP_COMMIT with deploy/onramp/patches/*.patch
#               applied (only checked to apply; nothing here runs Ansible)
#
# Both chart trees get the Bitnami subcharts of 5g-control-plane, verified against the
# SHA-256 values in deploy/upstream.env. Downloads are cached in WORK_DIR/cache.
#
# Network: GitHub (or SDCORE_HELM_CHARTS_REPO / AETHER_ONRAMP_REPO, e.g. a local clone)
# and registry-1.docker.io for the subcharts, unless the cache already holds them.
#
# Usage: deploy/helm/prepare-chart.sh [WORK_DIR]

set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=../upstream.env
source "$repo/deploy/upstream.env"
work="$(mkdir -p "${1:-$repo/build/helm}" && cd "${1:-$repo/build/helm}" && pwd)"
cache="$work/cache"
mkdir -p "$cache"

# Keep Helm's repository configuration and caches out of the user's home.
export HELM_CACHE_HOME="$work/helm-home/cache" HELM_CONFIG_HOME="$work/helm-home/config" \
	HELM_DATA_HOME="$work/helm-home/data"

# checkout <source repo> <commit> <dir>: a clean tree of exactly that commit.
checkout() {
	local src="$1" commit="$2" dir="$3"
	rm -rf "${dir:?}"
	git init -q "$dir"
	git -C "$dir" fetch -q --depth 1 "$src" "$commit"
	git -C "$dir" -c advice.detachedHead=false checkout -q FETCH_HEAD
	[[ "$(git -C "$dir" rev-parse HEAD)" == "$commit" ]] || {
		echo "$dir: expected commit $commit" >&2
		exit 1
	}
}

# apply_patches <dir> <patch dir>
apply_patches() {
	local dir="$1" p
	for p in "$2"/*.patch; do
		echo "    $(basename "$p")"
		git -C "$dir" apply --check "$p"
		git -C "$dir" apply "$p"
	done
}

verify() { # verify <sha256> <file>
	echo "$1  $2" | sha256sum -c --quiet -
}

echo "==> sdcore-helm-charts ${SDCORE_HELM_CHARTS_COMMIT:0:12}"
checkout "${SDCORE_HELM_CHARTS_REPO:-$SDCORE_HELM_CHARTS_URL}" "$SDCORE_HELM_CHARTS_COMMIT" "$work/upstream"
rm -rf "${work:?}/patched"
git -c advice.detachedHead=false clone -q --no-hardlinks "$work/upstream" "$work/patched"
apply_patches "$work/patched" "$repo/deploy/helm/patches"

echo "==> Bitnami subcharts of 5g-control-plane"
if ! { [[ -f "$cache/$MONGODB_CHART" && -f "$cache/$KAFKA_CHART" ]] &&
	verify "$MONGODB_CHART_SHA256" "$cache/$MONGODB_CHART" &&
	verify "$KAFKA_CHART_SHA256" "$cache/$KAFKA_CHART"; } 2>/dev/null; then
	helm dependency update "$work/upstream/5g-control-plane"
	cp "$work/upstream/5g-control-plane/charts/$MONGODB_CHART" \
		"$work/upstream/5g-control-plane/charts/$KAFKA_CHART" "$cache/"
fi
verify "$MONGODB_CHART_SHA256" "$cache/$MONGODB_CHART"
verify "$KAFKA_CHART_SHA256" "$cache/$KAFKA_CHART"
for tree in upstream patched; do
	mkdir -p "$work/$tree/5g-control-plane/charts"
	cp "$cache/$MONGODB_CHART" "$cache/$KAFKA_CHART" "$work/$tree/5g-control-plane/charts/"
done

echo "==> aether-onramp ${AETHER_ONRAMP_COMMIT:0:12}"
checkout "${AETHER_ONRAMP_REPO:-$AETHER_ONRAMP_URL}" "$AETHER_ONRAMP_COMMIT" "$work/onramp"
apply_patches "$work/onramp" "$repo/deploy/onramp/patches"

echo "prepared $work"
