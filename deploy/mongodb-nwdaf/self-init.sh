#!/bin/bash
# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
#
# Self-initialising entrypoint of the dedicated NWDAF MongoDB. It replaces "mongod started
# directly, then init-direct.sh through kubectl exec":
# the container itself starts mongod exactly as values-lab-direct-start.yaml does (replica set,
# keyfile, --auth), then performs the same idempotent initialisation from inside its own process,
# through the localhost exception, with no kubectl exec:
#   - replSetInitiate when the member has no replica set configuration;
#   - user root on admin when the localhost exception is still open (no user yet);
#   - user nwdaf with readWrite on nwdaf when missing;
#   - a check that the nwdaf password from the Secret authenticates.
# Only after that succeeds does it create READY_FILE, which the readiness probe tests; it removes
# it at start (the pod's /tmp survives a container restart) and before shutdown. A failed step
# is retried every INIT_RETRY_SECONDS while mongod keeps running (the pod stays not ready); a
# mongod that exits ends the container with its exit status. SIGTERM/SIGINT are passed to mongod
# so that it shuts down cleanly (persistent volume). Passwords are read by mongosh from the
# mounted Secret files and are never printed or passed on a command line.
#
# Everything has the in-container default and can be overridden for the offline tests
# (test/mongoinit): MONGOD, MONGOSH, SECRETS_DIR, DBPATH, KEYFILE, PORT, BIND_IP, RS_NAME, RS_HOST,
# READY_FILE, INIT_RETRY_SECONDS, INIT_TIMEOUT_SECONDS.
set -u
MONGOD=${MONGOD:-/opt/bitnami/mongodb/bin/mongod}
MONGOSH=${MONGOSH:-/opt/bitnami/mongodb/bin/mongosh}
export SECRETS_DIR=${SECRETS_DIR:-/opt/bitnami/mongodb/secrets}
DBPATH=${DBPATH:-/bitnami/mongodb/data/db}
KEYFILE=${KEYFILE:-/opt/bitnami/mongodb/conf/keyfile}
PORT=${PORT:-27017}
BIND_IP=${BIND_IP:-}
export RS_NAME=${RS_NAME:-rsnwdaf}
export RS_HOST=${RS_HOST:-nwdaf-mongodb-0.nwdaf-mongodb-headless.nwdaf-store.svc.cluster.local:27017}
READY_FILE=${READY_FILE:-/tmp/nwdaf-mongodb-ready}
INIT_RETRY_SECONDS=${INIT_RETRY_SECONDS:-30}
INIT_TIMEOUT_SECONDS=${INIT_TIMEOUT_SECONDS:-300}

log() { echo "$(date -u +%FT%TZ) self-init: $*"; }

rm -f "$READY_FILE"
install -m 400 "$SECRETS_DIR/mongodb-replica-set-key" "$KEYFILE" || { log "cannot install the replica-set key"; exit 1; }
mkdir -p "$DBPATH" || { log "cannot create $DBPATH"; exit 1; }

bind=(--bind_ip_all)
[ -n "$BIND_IP" ] && bind=(--bind_ip "$BIND_IP")
"$MONGOD" --dbpath "$DBPATH" --port "$PORT" "${bind[@]}" --replSet "$RS_NAME" --keyFile "$KEYFILE" --auth &
MONGOD_PID=$!
log "mongod started (pid $MONGOD_PID, replica set $RS_NAME, member $RS_HOST)"

stop() { log "signal received: stopping mongod"; rm -f "$READY_FILE"; kill -TERM "$MONGOD_PID" 2>/dev/null; }
trap stop TERM INT

# The initialisation, idempotent: every step checks before it acts.
INIT_JS='
const fs = require("fs");
const sec = f => fs.readFileSync(process.env.SECRETS_DIR + "/" + f, "utf8").trim();
const admin = db.getSiblingDB("admin");
if (!admin.hello().setName) {
  const r = admin.runCommand({replSetInitiate: {_id: process.env.RS_NAME, members: [{_id: 0, host: process.env.RS_HOST}]}});
  if (r.ok !== 1 && r.codeName !== "AlreadyInitialized") { throw new Error("replSetInitiate: " + (r.codeName || r.errmsg)); }
  print("replica set " + process.env.RS_NAME + " initiated");
} else { print("replica set " + admin.hello().setName + " already configured"); }
for (let i = 0; i < 120 && !admin.hello().isWritablePrimary; i++) sleep(1000);
if (!admin.hello().isWritablePrimary) { throw new Error("not primary after 120 s"); }
const rootPw = sec("mongodb-root-password");
let authed = false;
try { authed = admin.auth("root", rootPw).ok === 1; } catch (e) { authed = false; }
if (!authed) {
  admin.createUser({user: "root", pwd: rootPw, roles: ["root"]});
  if (admin.auth("root", rootPw).ok !== 1) { throw new Error("root authentication failed after createUser"); }
  print("created user root@admin");
} else { print("user root@admin exists"); }
const nw = db.getSiblingDB("nwdaf");
if (nw.getUser("nwdaf") === null) {
  nw.createUser({user: "nwdaf", pwd: sec("mongodb-passwords"), roles: [{role: "readWrite", db: "nwdaf"}]});
  print("created user nwdaf@nwdaf (readWrite on nwdaf)");
} else { print("user nwdaf@nwdaf exists"); }
const check = new Mongo("mongodb://127.0.0.1:" + process.env.PORT + "/?directConnection=true");
let nwOK = false;
try { nwOK = check.getDB("nwdaf").auth("nwdaf", sec("mongodb-passwords")).ok === 1; } catch (e) { nwOK = false; }
if (!nwOK) { throw new Error("the nwdaf password from the Secret does not authenticate (Secret and database disagree)"); }
print("nwdaf credentials verified");
'
export PORT
init_once() {
  timeout "$INIT_TIMEOUT_SECONDS" "$MONGOSH" --quiet \
    "mongodb://127.0.0.1:$PORT/?directConnection=true&serverSelectionTimeoutMS=60000&connectTimeoutMS=60000" \
    --eval "$INIT_JS" 2>&1 | sed 's/^/  mongosh: /'
  return "${PIPESTATUS[0]}"
}
(
  # A cheap TCP wait (no mongosh process) until mongod listens, at most 120 s.
  for _ in $(seq 1 120); do (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && break; sleep 1; done
  until init_once; do
    kill -0 "$MONGOD_PID" 2>/dev/null || exit 0
    log "initialisation not complete; retrying in ${INIT_RETRY_SECONDS}s (the pod stays not ready)"
    sleep "$INIT_RETRY_SECONDS"
  done
  touch "$READY_FILE" && log "initialised: ready"
) &
INIT_PID=$!

rc=0
wait "$MONGOD_PID"; rc=$?
while kill -0 "$MONGOD_PID" 2>/dev/null; do wait "$MONGOD_PID"; rc=$?; done
kill "$INIT_PID" 2>/dev/null
rm -f "$READY_FILE"
log "mongod exited with status $rc"
exit "$rc"
