<!--
SPDX-FileCopyrightText: 2026 TOSSI Foundation
SPDX-License-Identifier: Apache-2.0
-->

# Dedicated MongoDB for the NWDAF

The NWDAF keeps its subscription state in MongoDB. TossiCore's own MongoDB (`rs0`) is shared by
every NF, has no authentication in the TossiCore Helm values and no persistence. Enabling
authentication on `rs0` would change every TossiCore NF's database URL, so the NWDAF gets its own
authenticated instance instead. The chart requires it whenever the NWDAF uses a store.

## What is deployed

| Item | Value |
|---|---|
| Chart | Bitnami `mongodb` 16.5.45, the subchart the TossiCore Helm chart already uses for `rs0`. The TossiCore chart ships it unpacked in `charts/5g-control-plane/charts/mongodb` |
| Image | `docker.io/bitnamilegacy/mongodb`, the repository the TossiCore Helm values set for `rs0`, with the chart's tag (8.0.13). Make sure the node already has it if nothing may be pulled |
| Release, namespace | `nwdaf-mongodb` in its own namespace `nwdaf-store`, so no TossiCore Helm operation touches it |
| Topology | a one-member replica set `rsnwdaf`, so that majority and retryable writes behave as in production |
| Authentication | on. Root user `root`; user `nwdaf` with `readWrite` on database `nwdaf` only. The passwords and the replica-set key are in Secret `nwdaf-mongodb-auth`, never in Git |
| NWDAF access | Secret `nwdaf-mongodb-url` (key `url`) in `aether-5gc`, mounted read-only at `/etc/nwdaf/mongodb/url`, with `mongodb.urlFile` pointing there in the NWDAF Helm values. The NWDAF ConfigMap holds no credentials, and the NWDAF logs the URL with the password redacted |
| Network | a NetworkPolicy that allows ingress on 27017 only from pods `app: nwdaf` in `aether-5gc` (and the member itself). It is enforced only if the cluster's CNI enforces NetworkPolicy |
| Content | subscription state only (`sb_subscriptions`, `nb_subscriptions`, `meta`). Raw notifications are not stored (privacy: aggregates only); a `sb_notifications` collection from an earlier version is neither read, re-indexed nor deleted by the NWDAF |
| Probes | liveness timeout 30 s and readiness timeout 15 s, longer than the chart defaults, which fail on a CPU-saturated host |
| Resources | 2 CPU / 512 Mi requested, 2 CPU / 1 Gi limit, so that neither the first-boot initialisation nor a `mongosh` probe is throttled past its timeout |

## Files

| File | Use |
|---|---|
| `values.yaml` | the base values: replica set, authentication, NetworkPolicy, resources; emptyDir storage |
| `values-self-init.yaml` | **recommended start.** The container runs `self-init.sh`, which starts `mongod` and initialises the replica set and users itself through the localhost exception, with no `kubectl exec`. The pod becomes ready only after the `nwdaf` credentials are verified |
| `self-init.sh` | the entrypoint above. The copy embedded in `values-self-init.yaml` must stay identical to it |
| `values-persistence.yaml` | a persistent volume instead of emptyDir, for a cluster without a StorageClass; pair it with `pv-node1.yaml` |
| `pv-node1.yaml` | a local PersistentVolume with node affinity; set the node name and create the directory first (see the file) |
| `values-direct-start.yaml`, `init-direct.sh` | an older alternative to self-init: `mongod` starts directly with TCP probes, and `init-direct.sh` initialises it through `kubectl exec` |

## Install

Run the commands from the `nwdaf/` directory, with `kubectl` and Helm 3 pointed at the cluster.
Set `CHART` to the MongoDB chart first:

```sh
# The chart ships with the TossiCore Helm chart, no download needed.
CHART=<path to the TossiCore chart>/charts/5g-control-plane/charts/mongodb
```

Create the namespace and the two Secrets. The passwords only ever exist in the Secrets:

```sh
NS=nwdaf-store
kubectl create namespace $NS
ROOT_PW=$(openssl rand -base64 30 | tr -d '/+=' | cut -c1-32)
NWDAF_PW=$(openssl rand -base64 30 | tr -d '/+=' | cut -c1-32)
RS_KEY=$(openssl rand -base64 756 | tr -d '\n')
kubectl -n $NS create secret generic nwdaf-mongodb-auth \
  --from-literal=mongodb-root-password="$ROOT_PW" \
  --from-literal=mongodb-passwords="$NWDAF_PW" \
  --from-literal=mongodb-replica-set-key="$RS_KEY"
kubectl -n aether-5gc create secret generic nwdaf-mongodb-url --from-literal=url=\
"mongodb://nwdaf:${NWDAF_PW}@nwdaf-mongodb-0.nwdaf-mongodb-headless.${NS}.svc.cluster.local:27017/nwdaf?authSource=nwdaf&replicaSet=rsnwdaf"
unset ROOT_PW NWDAF_PW RS_KEY
```

Then install the chart with the self-initialising start. Leave out the persistence file (and the
PersistentVolume) to keep emptyDir:

```sh
kubectl apply -f deploy/mongodb-nwdaf/pv-node1.yaml        # after editing the node name
helm install nwdaf-mongodb "$CHART" -n $NS \
  -f deploy/mongodb-nwdaf/values.yaml \
  -f deploy/mongodb-nwdaf/values-self-init.yaml \
  -f deploy/mongodb-nwdaf/values-persistence.yaml
kubectl -n $NS rollout status statefulset/nwdaf-mongodb --timeout=10m
```

The StatefulSet's volume claim template cannot be changed in place: moving an existing release
from emptyDir to the persistent volume means deleting and recreating the StatefulSet (the
emptyDir data is lost either way). With emptyDir, a recreated pod starts empty and the NWDAF's
stored state is gone; self-init initialises the new member again by itself.

## Checks

```sh
kubectl -n nwdaf-store get pods,pvc,svc,networkpolicy
kubectl -n nwdaf-store logs nwdaf-mongodb-0 -c mongodb | grep -E 'self-init:|mongosh:'
```

The log shows the replica set initiated (or "already configured" after a restart), the users
created (or "exists"), "nwdaf credentials verified" and finally "self-init: initialised: ready".
Once the NWDAF uses the store
(`mongodb.urlFile` set as above), its metric `nwdaf_mongodb_up` is 1 and
`/readyz` answers ok.

## Removal

Switch the NWDAF to another store first, then:

```sh
helm -n nwdaf-store uninstall nwdaf-mongodb
kubectl -n nwdaf-store delete pvc -l app.kubernetes.io/instance=nwdaf-mongodb   # deletes the stored data
kubectl delete pv nwdaf-mongodb-datadir-0                                       # if created; Retain keeps the files on the node
kubectl -n aether-5gc delete secret nwdaf-mongodb-url
kubectl delete namespace nwdaf-store
```

None of these steps touches TossiCore's `rs0`.
