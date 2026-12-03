#!/bin/bash
# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
#
# Runs the real TossiCore NRF, isolated on loopback, for `make realnrf-test`:
#   scripts/realnrf.sh start | stop
# The NRF is the TossiCore image docker.io/adityagairola23/nrf:3.1.3-fe7e619-tossi, pinned by digest. It
# must already be in the local Docker image store; it is never pulled (docker pull it once, or
# export it from a cluster's containerd with ctr images export and docker load it). It runs
# with --network host but binds 127.0.0.1 only, with its own throw-away one-member replica set
# (user-level mongod, never port 27017 or a shared rs0). Needs sudo for docker, and mongod and
# mongosh in PATH.
set -euo pipefail

NRF_IMAGE="docker.io/adityagairola23/nrf:3.1.3-fe7e619-tossi"
NRF_PORT="${REALNRF_PORT:-29610}"
MONGO_PORT="${REALNRF_MONGO_PORT:-27317}"
WORK="${REALNRF_DIR:-${TMPDIR:-/tmp}/nwdaf-realnrf}"
CONTAINER=nwdaf-realnrf

start() {
	if [ "$MONGO_PORT" = 27017 ]; then
		echo "refusing port 27017" >&2
		exit 1
	fi
	sudo docker image inspect "$NRF_IMAGE" >/dev/null 2>&1 || {
		echo "image $NRF_IMAGE is not in the local Docker store (docker pull it, then check the digest)" >&2
		exit 1
	}
	mkdir -p "$WORK"
	rm -rf -- "${WORK:?}/mongo-data"
	mkdir -p "$WORK/mongo-data"
	# ttlMonitorSleepSecs=1: MongoDB removes expired NF profiles within a second instead of
	# a minute. A server setting only; the NRF and its expiry rule are unchanged.
	setsid nohup mongod --replSet rsnrf --bind_ip 127.0.0.1 --port "$MONGO_PORT" --dbpath "$WORK/mongo-data" \
		--setParameter ttlMonitorSleepSecs=1 --logpath "$WORK/mongod.log" >/dev/null 2>&1 </dev/null &
	for _ in $(seq 60); do mongosh --quiet --port "$MONGO_PORT" --eval 'db.runCommand({ping: 1}).ok' >/dev/null 2>&1 && break; sleep 1; done
	mongosh --quiet --port "$MONGO_PORT" --eval "rs.initiate({_id: 'rsnrf', members: [{_id: 0, host: '127.0.0.1:$MONGO_PORT'}]})" >/dev/null
	for _ in $(seq 60); do [ "$(mongosh --quiet --port "$MONGO_PORT" --eval 'db.hello().isWritablePrimary')" = true ] && break; sleep 1; done

	# The TossiCore chart's NRF configuration (ConfigMap aether-5gc/nrf), except: this MongoDB,
	# plain http on loopback, and an unreachable webuiUri (every NF registered in the tests
	# supplies plmnList, so the NRF never asks webui).
	cat >"$WORK/nrfcfg.yaml" <<EOF
info: {version: 1.0.0, description: NRF local test configuration}
configuration:
  MongoDBName: aether
  MongoDBUrl: mongodb://127.0.0.1:$MONGO_PORT/?replicaSet=rsnrf
  mongoDBStreamEnable: false
  mongodb: {name: aether, url: "mongodb://127.0.0.1:$MONGO_PORT/?replicaSet=rsnrf"}
  nfKeepAliveTime: 60
  nfProfileExpiryEnable: true
  sbi: {bindingIPv4: 127.0.0.1, port: $NRF_PORT, registerIPv4: 127.0.0.1, scheme: http}
  serviceNameList: [nnrf-nfm, nnrf-disc]
  webuiUri: http://127.0.0.1:1
logger: {NRF: {debugLevel: info}, Util: {debugLevel: info}}
EOF
	sudo docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
	sudo docker run -d --name "$CONTAINER" --network host -v "$WORK/nrfcfg.yaml:/opt/nrfcfg.yaml:ro" \
		"$NRF_IMAGE" nrf --cfg /opt/nrfcfg.yaml >/dev/null
	local url="http://127.0.0.1:$NRF_PORT/nnrf-disc/v1/nf-instances?target-nf-type=AMF&requester-nf-type=NWDAF"
	for _ in $(seq 60); do curl -sf -o /dev/null "$url" && break; sleep 1; done
	curl -sf -o /dev/null "$url"
	echo "NWDAF_REAL_NRF=http://127.0.0.1:$NRF_PORT"
	echo "NWDAF_REAL_NRF_MONGO=mongodb://127.0.0.1:$MONGO_PORT/?replicaSet=rsnrf"
}

stop() {
	mkdir -p "$WORK"
	sudo docker logs "$CONTAINER" >"$WORK/nrf.log" 2>&1 || true
	sudo docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
	mongosh --quiet --port "$MONGO_PORT" --eval 'db.getSiblingDB("admin").shutdownServer({force: true})' >/dev/null 2>&1 || true
	echo "stopped; NRF log in $WORK/nrf.log"
}

case "${1:-}" in
start) start ;;
stop) stop ;;
*)
	echo "usage: $0 start|stop" >&2
	exit 2
	;;
esac
