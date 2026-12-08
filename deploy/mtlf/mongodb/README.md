<!--
SPDX-FileCopyrightText: 2026 TOSSI Foundation
SPDX-License-Identifier: Apache-2.0
-->

# The MTLF's own MongoDB user (least privilege)

The MTLF reads only the NWDAF's one-minute aggregates: `find` (and `distinct`, which MongoDB
authorises by `find`) on `nwdaf.agg_series`. It does not use the NWDAF's MongoDB user. The NWDAF's
user `nwdaf` has `readWrite` on the whole database, and stays the NWDAF's alone
(`deploy/mongodb-nwdaf`, Secret `nwdaf-mongodb-url`).

| Item | Value |
|---|---|
| Role | `mtlfHistoryReader` in database `nwdaf`: privileges `[{resource: {db: nwdaf, collection: agg_series}, actions: [find]}]`, no inherited roles |
| User | `nwdaf-mtlf`, authentication database `nwdaf`, role `mtlfHistoryReader` only |
| Password | Secret `nwdaf-store/nwdaf-mtlf-db-password` (key `password`, at least 24 characters) |
| MTLF URL | Secret `aether-5gc/nwdaf-mtlf-mongodb-url` (key `url`), mounted read-only at `/etc/nwdaf/mongodb/url` by `deploy/mtlf/mtlf.yaml` |
| Guard | The MTLF checks its credential's effective privileges (`connectionStatus`, no data read). It refuses to start, and skips every training run, with anything broader than `find` on `<database>.agg_series` (the NWDAF's user, root). `--allow-broad-db-credentials` lifts this for development only. Against a server without authentication (tests) it logs that the check does not apply. `test/contract/mtlf_manifest_test.go` keeps the manifest on the MTLF's own Secret |

Passwords exist only in Secrets. They are never in these files, a ConfigMap, Helm values, the
command line or a terminal. The Jobs receive them as environment variables from the Secrets, and
`make-url-secret.py` passes the new Secret to kubectl on stdin.

## Files

| File | Purpose |
|---|---|
| `role-apply.js` | Creates or updates the role and the user to the definition above (idempotent) |
| `role-verify.js` | Logs in as `nwdaf-mtlf`: reading `agg_series` works; inserts, updates, other collections, `listCollections` and creating a collection are refused (code 13); the effective privileges are exactly the role's. Exit status 1 on any failure |
| `role-rollback.js` | Drops the user and the role (only after the MTLF has stopped using them) |
| `role-apply-job.yaml`, `role-verify-job.yaml` | One-off Jobs in `nwdaf-store` that run the scripts with `mongosh` from the database's own image (`SCRIPT=rollback.js` for the rollback) |
| `make-url-secret.py` | Builds `nwdaf-mtlf-mongodb-url` from the NWDAF's URL (hosts and options kept) with the MTLF's user and password; dry run by default, `--apply` to create, `--replace` to rotate |

## Provisioning

Requirements: the dedicated NWDAF MongoDB of `deploy/mongodb-nwdaf` (namespace `nwdaf-store`,
replica set `rsnwdaf`, root password in `nwdaf-mongodb-auth`), and `deploy/mtlf/mongodb-access.yaml`
applied (the NetworkPolicy that admits the MTLF).

1. Password Secret, generated without showing it:

   ```sh
   openssl rand -base64 36 | tr -d '\n' | kubectl -n nwdaf-store create secret generic \
     nwdaf-mtlf-db-password --from-file=password=/dev/stdin
   ```

2. Role and user:

   ```sh
   cd deploy/mtlf/mongodb
   kubectl -n nwdaf-store create configmap nwdaf-mtlf-role-js --from-file=apply.js=role-apply.js \
     --from-file=verify.js=role-verify.js --from-file=rollback.js=role-rollback.js
   kubectl -n nwdaf-store apply -f role-apply-job.yaml
   kubectl -n nwdaf-store logs job/nwdaf-mtlf-role-apply
   ```

   The log ends with `check: roles [{"role":"mtlfHistoryReader","db":"nwdaf"}], privileges
   [{"resource":{"db":"nwdaf","collection":"agg_series"},"actions":["find"]}]`.

3. Verification:

   ```sh
   kubectl -n nwdaf-store apply -f role-verify-job.yaml
   kubectl -n nwdaf-store logs job/nwdaf-mtlf-role-verify
   ```

   The log ends with `ALL PASS`.

4. The MTLF's URL Secret (dry run first; it prints only a redacted URL):

   ```sh
   ./make-url-secret.py && ./make-url-secret.py --apply
   ```

5. Deploy or restart the MTLF (`kubectl -n aether-5gc apply -f deploy/mtlf/mtlf.yaml`). Its log
   shows `MongoDB credential nwdaf-mtlf@nwdaf: find on nwdaf.agg_series only`.

## Rotation

1. Replace the password Secret (as in step 1, with `kubectl create ... --dry-run=client -o yaml |
   kubectl replace -f -` instead of `create`).
2. Run `role-apply-job.yaml` again (delete the old Job first). It sets the new password.
3. Run `./make-url-secret.py --replace`.
4. Restart the MTLF (`kubectl -n aether-5gc rollout restart deployment/nwdaf-mtlf`). It reads the
   URL file at start.
5. Run `role-verify-job.yaml` again: `ALL PASS`.

Between steps 2 and 4 the running MTLF still holds the old password. Its next training run fails
to authenticate and is logged, and it keeps serving its models. The NWDAF keeps its baselines.

## Rollback

1. Point the MTLF back. This needs a broader credential, so the MTLF must run with
   `--allow-broad-db-credentials`, or it refuses to start.
2. Then run the Job with `SCRIPT=rollback.js`, which drops only `nwdaf-mtlf` and
   `mtlfHistoryReader`.
3. Delete `nwdaf-mtlf-mongodb-url` and `nwdaf-mtlf-db-password`.
