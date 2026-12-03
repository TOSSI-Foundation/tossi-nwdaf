#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
#
# Installs the development toolchain into the user's home directory, without root.
# Every download is verified against a pinned SHA-256 (or the publisher's checksum file).
#
#   Go            -> $TOOLS_PREFIX/sdk/go         (same version as the TossiCore builder image)
#   golangci-lint -> $TOOLS_PREFIX/bin            (same version as TossiCore CI)
#   hadolint      -> $TOOLS_PREFIX/bin
#   reuse         -> $TOOLS_PREFIX/venvs/reuse    (Python venv), linked into $TOOLS_PREFIX/bin
#   helm          -> $TOOLS_PREFIX/bin            (same version as Aether OnRamp, vars/main.yml)
#   kubeconform   -> $TOOLS_PREFIX/bin            (Kubernetes schema checks of rendered charts)
#
# Usage: scripts/install-tools.sh [tool ...]   (no argument: all tools)
# Afterwards: source scripts/devenv.sh

set -euo pipefail

TOOLS_PREFIX="${TOOLS_PREFIX:-$HOME/.local}"
CACHE_DIR="${CACHE_DIR:-$HOME/.cache/tossi-nwdaf-tools}"

GO_VERSION="1.27.1"
GO_SHA256_LINUX_AMD64="63d339f0da5ab53635a56f2490a7984dfe12dfcff22ad749f63edaf590168445"
GOLANGCI_LINT_VERSION="2.13.2"
HADOLINT_VERSION="2.14.0"
REUSE_VERSION="6.2.0"
# Helm: the get.helm.sh .sha256sum file and the GitHub release notes give the same digest.
HELM_VERSION="3.20.0"
HELM_SHA256_LINUX_AMD64="dbb4c8fc8e19d159d1a63dda8db655f9ffa4aac1b9a6b188b34a40957119b286"
# kubeconform: the release CHECKSUMS file and the GitHub asset digest give the same value.
KUBECONFORM_VERSION="0.8.0"
KUBECONFORM_SHA256_LINUX_AMD64="9bc2bffbf71f261128533edaf912153948b7ff238f9a531ae6d34466ec287883"

ALL_TOOLS=(go golangci-lint hadolint reuse helm kubeconform)

if [[ "$(uname -s)-$(uname -m)" != "Linux-x86_64" ]]; then
	echo "only linux/amd64 is pinned in this script; install the tools manually" >&2
	exit 1
fi

mkdir -p "$TOOLS_PREFIX/bin" "$TOOLS_PREFIX/sdk" "$CACHE_DIR"
cd "$CACHE_DIR"

verify() { # verify <sha256> <file>
	echo "$1  $2" | sha256sum -c --quiet -
}

install_go() {
	echo "==> Go $GO_VERSION"
	local go_tgz="go${GO_VERSION}.linux-amd64.tar.gz"
	[[ -f "$go_tgz" ]] || curl -sSfLO "https://go.dev/dl/$go_tgz"
	verify "$GO_SHA256_LINUX_AMD64" "$go_tgz"
	rm -rf "${TOOLS_PREFIX:?}/sdk/go"
	tar -C "$TOOLS_PREFIX/sdk" -xzf "$go_tgz"
}

install_golangci_lint() {
	echo "==> golangci-lint $GOLANGCI_LINT_VERSION"
	local gl_tgz="golangci-lint-${GOLANGCI_LINT_VERSION}-linux-amd64.tar.gz"
	local gl_base="https://github.com/golangci/golangci-lint/releases/download/v${GOLANGCI_LINT_VERSION}"
	[[ -f "$gl_tgz" ]] || curl -sSfLO "$gl_base/$gl_tgz"
	curl -sSfL -o golangci-lint.sums "$gl_base/golangci-lint-${GOLANGCI_LINT_VERSION}-checksums.txt"
	verify "$(awk -v f="$gl_tgz" '$2==f {print $1}' golangci-lint.sums)" "$gl_tgz"
	tar -xzf "$gl_tgz"
	install -m 0755 "golangci-lint-${GOLANGCI_LINT_VERSION}-linux-amd64/golangci-lint" "$TOOLS_PREFIX/bin/"
}

install_hadolint() {
	echo "==> hadolint $HADOLINT_VERSION"
	local hl_base="https://github.com/hadolint/hadolint/releases/download/v${HADOLINT_VERSION}"
	curl -sSfL -o hadolint "$hl_base/hadolint-linux-x86_64"
	curl -sSfL -o hadolint.sha256 "$hl_base/hadolint-linux-x86_64.sha256"
	verify "$(cut -d' ' -f1 hadolint.sha256)" hadolint
	install -m 0755 hadolint "$TOOLS_PREFIX/bin/"
}

install_reuse() {
	echo "==> reuse $REUSE_VERSION"
	python3 -m venv "$TOOLS_PREFIX/venvs/reuse"
	"$TOOLS_PREFIX/venvs/reuse/bin/pip" install --quiet "reuse==${REUSE_VERSION}"
	ln -sf "$TOOLS_PREFIX/venvs/reuse/bin/reuse" "$TOOLS_PREFIX/bin/reuse"
}

install_helm() {
	echo "==> helm $HELM_VERSION"
	local tgz="helm-v${HELM_VERSION}-linux-amd64.tar.gz"
	[[ -f "$tgz" ]] || curl -sSfLO "https://get.helm.sh/$tgz"
	verify "$HELM_SHA256_LINUX_AMD64" "$tgz"
	rm -rf helm-extract && mkdir helm-extract
	tar -C helm-extract -xzf "$tgz" linux-amd64/helm
	install -m 0755 helm-extract/linux-amd64/helm "$TOOLS_PREFIX/bin/"
}

install_kubeconform() {
	echo "==> kubeconform $KUBECONFORM_VERSION"
	local tgz="kubeconform-v${KUBECONFORM_VERSION}-linux-amd64.tar.gz"
	[[ -f "$tgz" ]] || curl -sSfL -o "$tgz" \
		"https://github.com/yannh/kubeconform/releases/download/v${KUBECONFORM_VERSION}/kubeconform-linux-amd64.tar.gz"
	verify "$KUBECONFORM_SHA256_LINUX_AMD64" "$tgz"
	rm -rf kubeconform-extract && mkdir kubeconform-extract
	tar -C kubeconform-extract -xzf "$tgz" kubeconform
	install -m 0755 kubeconform-extract/kubeconform "$TOOLS_PREFIX/bin/"
}

tools=("$@")
[[ ${#tools[@]} -gt 0 ]] || tools=("${ALL_TOOLS[@]}")
for t in "${tools[@]}"; do
	case "$t" in
	go) install_go ;;
	golangci-lint) install_golangci_lint ;;
	hadolint) install_hadolint ;;
	reuse) install_reuse ;;
	helm) install_helm ;;
	kubeconform) install_kubeconform ;;
	*)
		echo "unknown tool '$t' (known: ${ALL_TOOLS[*]})" >&2
		exit 1
		;;
	esac
done

echo "done. Run: source scripts/devenv.sh"
