#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
#
# Fetches the pinned 3GPP Rel-18 OpenAPI files into api/3gpp/rel-18/yaml/ (git-ignored).
#
#   scripts/fetch-3gpp-apis.sh            download the files listed in manifest.sha256
#                                          from FORGE_COMMIT and verify every SHA-256
#   scripts/fetch-3gpp-apis.sh --update   recompute the file set by following $ref from
#                                          ROOT_FILES at FORGE_COMMIT, rewrite the manifest
#
# The files are (c) 3GPP Organizational Partners, all rights reserved. They are used as a
# local build input only and are never committed or redistributed by this repository.

set -euo pipefail

cd "$(dirname "$0")/.."
API_DIR="api/3gpp/rel-18"
YAML_DIR="$API_DIR/yaml"
MANIFEST="$API_DIR/manifest.sha256"
# shellcheck source=../api/3gpp/rel-18/source.env
source "$API_DIR/source.env"

fetch() { # fetch <file> -> $YAML_DIR/<file>
	# curl's own --retry skips TLS errors, which were seen intermittently on forge.3gpp.org,
	# so retry the whole transfer. Certificate verification is never disabled.
	local attempt
	for attempt in 1 2 3 4 5; do
		curl -sSfL -o "$YAML_DIR/$1" "$FORGE_RAW_BASE/$FORGE_COMMIT/$1" && return 0
		echo "retrying $1 (attempt $attempt failed)" >&2
		sleep $((attempt * 2))
	done
	return 1
}

mkdir -p "$YAML_DIR"
rm -f "$YAML_DIR/.verified"

if [[ "${1:-}" == "--update" ]]; then
	# Breadth-first walk over "$ref: 'TSxxxxx_*.yaml#..." references.
	declare -A seen=()
	queue=($ROOT_FILES)
	while ((${#queue[@]})); do
		f="${queue[0]}"
		queue=("${queue[@]:1}")
		[[ -n "${seen[$f]:-}" ]] && continue
		seen[$f]=1
		[[ -f "$YAML_DIR/$f" ]] || fetch "$f"
		while read -r dep; do
			[[ -z "${seen[$dep]:-}" ]] && queue+=("$dep")
		done < <(grep -oE "\\\$ref: *['\"]?[A-Za-z0-9_.-]+\.yaml#" "$YAML_DIR/$f" |
			sed -E "s/.*[ '\"]([A-Za-z0-9_.-]+\.yaml)#/\1/" | sort -u)
	done
	(cd "$YAML_DIR" && printf '%s\n' "${!seen[@]}" | sort | xargs sha256sum) >"$MANIFEST"
	echo "manifest rewritten: $(wc -l <"$MANIFEST") files at $FORGE_COMMIT"
fi

[[ -s "$MANIFEST" ]] || { echo "missing $MANIFEST; run with --update" >&2; exit 1; }

while read -r sum file; do
	if [[ ! -f "$YAML_DIR/$file" ]] || ! echo "$sum  $YAML_DIR/$file" | sha256sum -c --quiet - >/dev/null 2>&1; then
		fetch "$file"
	fi
done <"$MANIFEST"

(cd "$YAML_DIR" && sha256sum -c --quiet "../manifest.sha256")
touch "$YAML_DIR/.verified"
echo "verified $(wc -l <"$MANIFEST") 3GPP files at $FORGE_COMMIT"
