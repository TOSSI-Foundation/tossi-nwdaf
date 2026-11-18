#!/bin/sh
# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-License-Identifier: Apache-2.0
#
# Helm post-renderer: sets one existing annotation of one rendered object to a given value
# and leaves every other byte of the manifest unchanged.
#
#   helm upgrade ... --post-renderer deploy/helm/postrender-pin-annotation.sh \
#     --post-renderer-args StatefulSet --post-renderer-args kafka-controller \
#     --post-renderer-args checksum/secret --post-renderer-args <live value>
#
# Why: on an sd-core 5.0.0 release, every helm upgrade renders a new checksum/secret pod
# annotation for the Bitnami Kafka StatefulSet although the Kafka Secret is unchanged, which
# would restart kafka-controller-0. Pinning the live value keeps an NWDAF-only upgrade
# NWDAF-only.
#
# It fails, writing nothing useful, unless the annotation is found exactly once in the
# object of that kind whose metadata.name matches.
set -eu

[ "$#" -eq 4 ] || { echo "usage: $0 <kind> <name> <annotation key> <value>" >&2; exit 2; }

awk -v kind="$1" -v name="$2" -v key="$3" -v value="$4" '
	function reset() { k = ""; n = ""; inmeta = 0 }
	BEGIN { reset(); hits = 0 }
	/^---/ { reset() }
	/^kind: / { k = $2 }
	/^metadata:/ { inmeta = 1 }
	inmeta && /^  name: / { n = $2; inmeta = 0 }
	k == kind && n == name && $1 == key ":" {
		sub(/:.*/, ": " value)
		hits++
	}
	{ print }
	END {
		if (hits != 1) {
			printf "postrender-pin-annotation: %s found %d times in %s/%s (want 1)\n", key, hits, kind, name > "/dev/stderr"
			exit 1
		}
	}
'
