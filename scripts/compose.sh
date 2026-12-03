#!/bin/bash
# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
#
# Runs the compose suite stack (test/compose/compose.yaml) for `make compose-test`:
#   scripts/compose.sh up | down | logs <service> | kill <service> | stop <service> |
#                      start <service> | restart <service>
# The images come from the environment (S15_AMF_IMAGE, S15_SMF_IMAGE, S15_NWDAF_IMAGE) and
# must be in the local Docker store: nothing is pulled. `down` saves every service log in
# $S15_EVIDENCE (default build/compose-s15). Needs sudo for docker, as the image builds do.
set -euo pipefail
cd "$(dirname "$0")/.."
DC=(sudo --preserve-env=S15_AMF_IMAGE,S15_SMF_IMAGE,S15_NWDAF_IMAGE docker compose -f test/compose/compose.yaml)
EVIDENCE="${S15_EVIDENCE:-build/compose-s15}"

case "${1:-}" in
up)
	"${DC[@]}" up -d --wait --wait-timeout 300
	"${DC[@]}" ps
	;;
down)
	mkdir -p "$EVIDENCE"
	for s in mongo nrf amf smf nwdaf; do
		"${DC[@]}" logs --no-color --timestamps "$s" >"$EVIDENCE/$s.log" 2>&1 || true
	done
	"${DC[@]}" down -v --timeout 30
	echo "stopped; logs in $EVIDENCE"
	;;
logs) "${DC[@]}" logs --no-color --timestamps "${2:?service}" ;;
kill) "${DC[@]}" kill -s SIGKILL "${2:?service}" ;;
stop | start | restart) "${DC[@]}" "$1" "${2:?service}" ;;
*)
	echo "usage: $0 up|down|logs|kill|stop|start|restart [service]" >&2
	exit 2
	;;
esac
