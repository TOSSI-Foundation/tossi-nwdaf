<!--
SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
SPDX-License-Identifier: Apache-2.0
-->

# Adding the NWDAF to SD-Core

Everything needed to run the NWDAF in an SD-Core 5.0.0 deployment (the chart Aether OnRamp
installs): replace eight NF images with patched ones, patch the chart, add one values file.
The NRF, webui and the other components stay as they are.

## Files

| Path | Content |
|---|---|
| `nf-patches/<nf>/` | the NF changes, as `git format-patch` series against the SD-Core tags below |
| `build-images.sh` | clones each NF at its tag, applies its patches and builds its image; builds the NWDAF image |
| `values.yaml` | the values that select those images, turn their NWDAF support on and deploy the NWDAF |

| NF | Tag | Change |
|---|---|---|
| AMF | v3.3.2 | Namf_EventExposure notifications (registration, connectivity, UEs per slice), load in the NRF heartbeat |
| SMF | v4.3.3 | Nsmf_EventExposure (PDU session establishment and release), load in the NRF heartbeat |
| AUSF, UDM, UDR, NSSF | v3.1.2 | load in the NRF heartbeat |
| PCF | v3.2.2 | load in the NRF heartbeat |
| UPF | v2.6.3 | the pfcp agent registers at the NRF with its load and serves Nupf_EventExposure (user-plane usage per PDU session) |

With their stock configuration the patched NFs behave as the upstream releases: load reporting
and the UPF's NRF registration and Nupf_EventExposure are off until configured, and Event
Exposure acts only on subscriptions.

## What the NWDAF then provides

| Analytics (Nnwdaf_AnalyticsInfo, Nnwdaf_EventsSubscription) | Source |
|---|---|
| `NF_LOAD` for the AMF, SMF, AUSF, UDM, UDR, PCF, NSSF and UPF: status and reported load | NRF discovery and heartbeat |
| `SLICE_LOAD_LEVEL`, `NSI_LOAD_LEVEL`: established PDU sessions per slice against a configured capacity | SMF events |

Prometheus metrics on port 9089 of the NWDAF, per slice: `nwdaf_slice_registered_ues` (AMF),
`nwdaf_slice_user_plane_bytes_total`, `nwdaf_slice_user_plane_packets_total`,
`nwdaf_slice_user_plane_throughput_bps` and `nwdaf_slice_user_plane_sessions` (UPF). All of it
is aggregate: no subscriber identity is stored, exported or logged.

## Steps

1. **Images.** Run `deploy/sdcore/build-images.sh` (Docker and access to GitHub needed;
   `REGISTRY=<prefix>` to change the name prefix, default `127.0.0.1:5000/`). Push the images to
   a registry the cluster pulls from, or import them into each node's container runtime, for
   example on RKE2:

   ```sh
   docker save <image> | sudo /var/lib/rancher/rke2/bin/ctr \
     -a /run/k3s/containerd/containerd.sock -n k8s.io images import -
   ```

2. **Chart.** Patch the published chart:

   ```sh
   helm pull oci://ghcr.io/omec-project/sd-core --version 5.0.0 --untar
   cd sd-core/charts
   for p in /path/to/sdcore-nwdaf/deploy/helm/patches/v5.0.0/*.patch; do patch -p1 < "$p"; done
   ```

   OnRamp installs from local charts with `core.helm.local_charts: true`; see
   `deploy/onramp/README.md`.

3. **NWDAF database.** Deploy the NWDAF's own MongoDB and its URL Secret `nwdaf-mongodb-url`
   in `aether-5gc` (`deploy/mongodb-nwdaf/README.md`).

4. **Values.** Edit `values.yaml` if needed (image prefix, slice, `nfLoadCpus`), then upgrade the
   release with the current values plus this file:

   ```sh
   helm -n aether-5gc get values sd-core > current.yaml
   helm -n aether-5gc upgrade sd-core ./sd-core -f current.yaml \
     -f /path/to/sdcore-nwdaf/deploy/sdcore/values.yaml --dry-run=server   # review, then without --dry-run
   ```

   This is how the reference lab (sd-core 5.0.0 installed by Aether OnRamp, af_packet UPF) was
   upgraded and tested.

## Checks

```sh
kubectl -n aether-5gc get pods          # all Running, nwdaf Ready
kubectl -n aether-5gc port-forward svc/nwdaf 9089 &
curl -s localhost:9089/metrics | grep -E '^nwdaf_(ee_subscriptions|slice_)'
```

One ACTIVE Event Exposure subscription per AMF, SMF and UPF, and after UEs register and send
traffic, per-slice figures, for example:

```
nwdaf_ee_subscriptions{kind="AMF_EE",state="ACTIVE"} 1
nwdaf_ee_subscriptions{kind="SMF_EE",state="ACTIVE"} 1
nwdaf_ee_subscriptions{kind="UPF_EE",state="ACTIVE"} 1
nwdaf_slice_registered_ues{snssai="1-010203"} 5
nwdaf_slice_user_plane_packets_total{direction="uplink",snssai="1-010203"} 35
nwdaf_slice_user_plane_sessions{snssai="1-010203"} 5
```

The analytics are served on the NWDAF's SBI (`https://nwdaf:29520`), for example
`GET /nnwdaf-analyticsinfo/v1/analytics?event-id=NF_LOAD` or `event-id=SLICE_LOAD_LEVEL` with an
`event-filter`; see TS 29.520.

## Notes

- `nfLoadCpus` is the CPU count the reported load is a percentage of; set it to the NF's CPU
  limit.
- The UPF reports usage only with `measure_flow: true` (the chart's default) and needs the
  NRF's CA (`nrfCaSecret`) because the chart's NRF serves https.
- The UPF's `nupf_ee.api_root` is the address the NWDAF uses for subscriptions: the UPF's
  `upf-http` Service.
