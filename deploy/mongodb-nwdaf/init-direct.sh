#!/bin/bash
# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
#
# Initializes the dedicated NWDAF MongoDB started by values-lab-direct-start.yaml: replica set
# rsnwdaf (one member), root user, and user nwdaf with readWrite on database nwdaf. It runs in the
# mongodb container through the localhost exception, reads the passwords from the mounted Secret
# files, and never prints them. Running it again changes nothing.
# Usage: init-direct.sh <kubectl command> <namespace>
set -euo pipefail
K=${1:?kubectl}; NS=${2:?namespace}
HOST="nwdaf-mongodb-0.nwdaf-mongodb-headless.${NS}.svc.cluster.local:27017"
$K -n "$NS" exec nwdaf-mongodb-0 -c mongodb -- timeout 600 mongosh --quiet \
  'mongodb://127.0.0.1:27017/?directConnection=true&serverSelectionTimeoutMS=60000&connectTimeoutMS=60000' --eval "
const fs = require('fs');
const sec = f => fs.readFileSync('/opt/bitnami/mongodb/secrets/' + f, 'utf8').trim();
const admin = db.getSiblingDB('admin');
let h = admin.hello();
if (!h.setName) {
  printjson(admin.runCommand({replSetInitiate: {_id: 'rsnwdaf', members: [{_id: 0, host: '$HOST'}]}}));
}
for (let i = 0; i < 120 && !admin.hello().isWritablePrimary; i++) sleep(1000);
h = admin.hello();
print('setName=' + h.setName + ' isWritablePrimary=' + h.isWritablePrimary);
if (!h.isWritablePrimary) { throw new Error('not primary after 120 s'); }
const rootPw = sec('mongodb-root-password');
let authed = false;
try { authed = admin.auth('root', rootPw).ok === 1; } catch (e) { authed = false; }
if (!authed) {
  admin.createUser({user: 'root', pwd: rootPw, roles: ['root']});
  admin.auth('root', rootPw);
  print('created user root@admin');
} else { print('user root@admin exists'); }
const nw = db.getSiblingDB('nwdaf');
if (nw.getUser('nwdaf') === null) {
  nw.createUser({user: 'nwdaf', pwd: sec('mongodb-passwords'), roles: [{role: 'readWrite', db: 'nwdaf'}]});
  print('created user nwdaf@nwdaf (readWrite on nwdaf)');
} else { print('user nwdaf@nwdaf exists'); }
"
