<!--
SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
SPDX-License-Identifier: Apache-2.0
-->

# SD-Core NWDAF

A 3GPP Release 18 Network Data Analytics Function (NWDAF) for
[SD-Core](https://github.com/omec-project) and Aether, written in Go.

The NWDAF collects data from the SD-Core control plane, computes network analytics and serves
them to other network functions over the standard Nnwdaf service APIs. It is built and deployed
like the other SD-Core network functions: one binary (`nwdaf -cfg <file>`), one container image,
and a deployment through the SD-Core Helm chart.

This version (0.1.0-dev, not yet released) provides **statistics** for three analytics: the load
of the AMF, SMF, AUSF, UDM, UDR, PCF, NSSF and UPF instances (`NF_LOAD`) and the load of network
slices (`SLICE_LOAD_LEVEL`, and `NSI_LOAD_LEVEL` for slices named by S-NSSAI). It also exports
per-slice figures as Prometheus metrics: registered UEs, and the user-plane volume, packets,
throughput and sessions the UPFs report.

To add it to an SD-Core deployment, see [`deploy/sdcore/README.md`](deploy/sdcore/README.md):
build the patched NF images, patch the chart, add one values file.

## What is implemented

| Area | Capability |
|---|---|
| **Analytics** | `NF_LOAD` statistics for the AMF, SMF, AUSF, UDM, UDR, PCF, NSSF and UPF instances: the share of NRF discoveries per NF status, and the average and peak of the load the NFs report to the NRF. CPU and memory usage only when a per-NF-type resource budget is configured. `SLICE_LOAD_LEVEL` statistics per configured S-NSSAI: established PDU sessions as a percentage of a configured capacity (`LOAD_LEVEL_INFORMATION` in Nnwdaf_AnalyticsInfo). `NSI_LOAD_LEVEL` from the same samples, for slices named by `nsiIdInfos` (S-NSSAI only) or `anySlice`: the same load level, the mean and variance of the established PDU sessions (`NUM_OF_PDU_SESS_ESTBL`) and, in threshold subscriptions, whether the threshold was reached (`EXCEED_LOAD_LEVEL_THR_IND`). |
| **Northbound APIs** (TS 29.520) | `Nnwdaf_AnalyticsInfo`: `GET .../analytics` for statistics over a past or current period. `Nnwdaf_EventsSubscription`: create, modify and delete subscriptions; PERIODIC and THRESHOLD notifications; immediate reports; report limits and monitoring duration; subscriptions kept in the store across restarts. |
| **Data collection** | Namf_EventExposure (registration and connectivity state, UEs per slice), Nsmf_EventExposure (PDU session establishment and release) and Nupf_EventExposure (user-plane usage per PDU session) subscriptions, with renewal, recreation and restart recovery; notifications are validated and counted in memory, not stored. |
| **NRF integration** | Registration and heartbeat with an NWDAF profile that advertises the served analytics (`nwdafInfo`); periodic discovery of the AMF, SMF and UPF instances and of the NF types followed for load only (AUSF, UDM, UDR, PCF and NSSF), with their status and their reported load. |
| **Storage** | MongoDB (replica set, authentication) or an in-memory store. A dedicated MongoDB deployment that initialises itself and keeps its data on a persistent volume is provided. |
| **Operations** | `/healthz`, `/readyz` and Prometheus `/metrics` (aggregate counters only); `nwdafctl`, a command-line consumer of the Nnwdaf APIs; patches that add the NWDAF to the SD-Core Helm chart and Aether OnRamp. |

The NWDAF needs NF changes that the released SD-Core images do not have. They are kept as
patch series in `deploy/sdcore/nf-patches`, against SD-Core AMF v3.3.2, SMF v4.3.3, AUSF,
UDM, UDR and NSSF v3.1.2, PCF v3.2.2 and UPF v2.6.3, and are off by default. The AMF notifies
registration and connectivity state changes and UEs per slice; the SMF implements
Nsmf_EventExposure for PDU session events; all seven control-plane NFs report their load to the
NRF in their heartbeat (`enableNfLoadReport`, `nfLoadCpus`); the UPF's pfcp agent registers at
the NRF with its load and serves Nupf_EventExposure. The NRF is used unmodified.

## Architecture

![SD-Core NWDAF architecture](assets/architecture.png)

*The NWDAF, the SD-Core network functions it uses, and the flows between them. Source:
[`assets/architecture.svg`](assets/architecture.svg).*

| Component | Role |
|---|---|
| NWDAF core (`service`, `context`, `factory`) | Loads and validates the configuration, keeps the inventory of followed NF instances, starts every component in order and shuts them down cleanly. |
| NRF integration (`nfregistration`, `nfstatus`, `consumer`) | Registers the NWDAF, sends heartbeats, and discovers the followed NF instances (AMF, SMF, UPF) every 60 s, with their status and reported load. AUSF, UDM, UDR, PCF and NSSF instances are followed by discovery alone, with no subscription of any kind (`dataCollection.nrfLoad.nfTypes`). |
| Data collection (`datacollection`, `callback`) | Holds one Event Exposure subscription per followed AMF, SMF and UPF instance, receives and counts their notifications, and recovers the subscriptions after a restart. Optionally samples pod CPU and memory from the Kubernetes metrics API. |
| Analytics registry and engines (`analytics`) | The registry tells the services which analytics are configured; the `NF_LOAD`, `SLICE_LOAD_LEVEL` and `NSI_LOAD_LEVEL` engines compute the statistics. The slice engines share one collector, which holds its own slice-filtered SMF subscriptions and keeps only counts, in memory. `upusage` sums the UPFs' usage reports per slice, also in memory. |
| Analytics services (`analyticsinfo`, `eventssubscription`, `producer`) | The northbound Nnwdaf APIs: answer analytics requests, manage analytics subscriptions and send notifications to each consumer's `notificationURI`. |
| Persistent storage (`internal/store`) | Event Exposure subscriptions and analytics subscriptions, in MongoDB or in memory. |

```
1. Collection   AMF, SMF, UPF  --Namf/Nsmf/Nupf_EventExposure notify-->  NWDAF  (counted in memory, not stored)
                AMF, SMF, AUSF, UDM, UDR, PCF, NSSF, UPF
                          --heartbeat with load-->  NRF  <--discovery every 60 s--  NWDAF
2. Computation  the engines compute NF_LOAD, SLICE_LOAD_LEVEL and NSI_LOAD_LEVEL over the requested period
3. Serving      consumer  --Nnwdaf_AnalyticsInfo GET-->  NWDAF  (statistics)
                consumer  --Nnwdaf_EventsSubscription-->  NWDAF  --notifications-->  consumer
```

## Building and testing

You need Linux on amd64 and Go 1.27.1 (`go.mod` requires Go 1.26 or later). The development
tools (golangci-lint 2.13.2, hadolint 2.14.0, reuse 6.2.0, Helm 3.20.0 and kubeconform 0.8.0)
are installed into your home directory, without root and with every download checked, by
`scripts/install-tools.sh`; then run `source scripts/devenv.sh`. The first build needs network
access to the 3GPP Forge and the Go module proxy.

```sh
make build             # fetch the pinned 3GPP YAMLs, generate the API types, build bin/nwdaf
make lint              # golangci-lint with every build tag
make test              # unit, contract and fake-peer tests, with the race detector
make integration-test  # loopback listeners, TLS and the built binary
make helm-check        # the Helm chart and OnRamp patches, rendered and validated offline
make docker-build      # build the container image
make help              # every target
```

`make mongo-test` needs a local `mongod`. `make realnrf-test` and `make compose-test` run the
real SD-Core NRF image (and, for the compose suite, the modified AMF and SMF images) in local
containers on loopback, and need Docker with those images already loaded. Some tests check
timing bounds and can fail on a heavily loaded host; re-run a failing timing test on its own
before treating it as a defect.

## Deployment

The NWDAF runs in an SD-Core 5.x control plane on Kubernetes, with the patched NFs.
[`deploy/sdcore/README.md`](deploy/sdcore/README.md) gives the steps for the sd-core 5.0.0
chart (the one Aether OnRamp installs). The details are in `deploy/helm/README.md` (chart
patches), `deploy/mongodb-nwdaf/README.md` (the NWDAF's own MongoDB) and
`deploy/onramp/README.md` (OnRamp). `config/nwdafcfg.yaml` is a commented sample configuration
for local development.

## Current limitations

- **Statistics only.** There are no predictions, no confidence values and no UE-level analytics.
  Analytics other than `NF_LOAD`, `SLICE_LOAD_LEVEL` and `NSI_LOAD_LEVEL` are rejected.
- **`NSI_LOAD_LEVEL`** serves the slice by S-NSSAI only: network slice instances (`nsiIds`) are
  refused, as are `snssais`/`snssaia` and the subsets other than `NUM_OF_PDU_SESS_ESTBL` and
  `EXCEED_LOAD_LEVEL_THR_IND` (so no `numOfUes`, `resUsage` or `nsiId`). A subscription takes
  exactly one `nsiLevelThrds` value, applied to every selected slice. The TS 29.520 features
  that carry these attributes (NsiLoad, NsiLoadExt, EneNA) are not negotiated.
- **`NF_LOAD` covers the AMF, SMF, AUSF, UDM, UDR, PCF, NSSF and UPF.** Other NF types (the
  NRF, the NWDAF itself) are neither followed nor reported, and NF sets are not supported.
  Load average and peak need the modified NFs with load reporting enabled; the value is the
  NF's own process CPU use as a percentage of `nfLoadCpus`, and the fields are left out without
  it. After an NF restart, its previous instance stays in the results, with status only, while
  it falls within the requested period. CPU and memory usage are reported
  only against an operator-configured budget per NF type and have not been validated in a live
  deployment. NF status shares are counted per NRF discovery (every 60 s), not weighted by time.
- **Slice load** is the mean of periodic samples over the requested period, capped at 100. It
  counts only the sessions the SMF reports: sessions an SMF restores after a restart, and events
  it drops, are not counted. An SMF restart is detected from its new NF instance ID in discovery
  (the SD-Core SMF takes one at every start), and the slice subscriptions there start again; an
  SMF that kept a fixed instance ID would be noticed only when the renewal is refused.
- **Restarts.** Threshold state is kept in memory, so a crossing that still holds is notified
  again after an NWDAF restart. Stored analytics subscriptions are served again only once they
  have been reloaded from the store, shortly after start-up; until then a PUT or DELETE of one is
  answered 503, so that the consumer retries.
- **Request checking.** Unsupported request attributes are rejected, including a filter attribute
  that belongs to the other API (an EventSubscription attribute in an AnalyticsInfo
  `event-filter`, or the reverse). No optional `supportedFeatures` are implemented.
- **User-plane usage** is exported as Prometheus metrics only, not as an Nnwdaf analytics. A UPF
  report without an S-NSSAI is counted under the slice label `unknown`.
- **Notifications** to consumers have been tested over HTTP/2 without TLS (h2c) only.

## Privacy and security

Analytics are aggregate: no subscriber identifier (SUPI) appears in analytics results, in
notifications to consumers or in metric labels, and UE-level analytics requests are refused.
Points that need care in a deployment:

- The Event Exposure notifications received from the AMF, SMF and UPF include SUPIs, GPSIs and
  UE addresses. They are processed in memory only (checked, decoded into event types and states,
  counted) and **never stored** (data-minimisation decision D-ALL-7 P1); the identities are
  discarded once a notification is counted. The database holds subscription state only. A
  `sb_notifications` collection written by an earlier version is left as it is: the NWDAF neither
  reads nor deletes it.
- The HTTP access log records the request path only, not the query string, so a consumer's UE
  identifiers in `tgt-ue` are not logged. Configuration errors show the MongoDB URL with its
  password redacted. Keep the URL out of the ConfigMap by using `mongodb.urlFile` with a Secret,
  as the Helm overlay does.

## Licence

Apache-2.0: see [`LICENSES/Apache-2.0.txt`](LICENSES/Apache-2.0.txt) and [`NOTICE.txt`](NOTICE.txt).
The project follows the [REUSE](https://reuse.software) specification.

The 3GPP OpenAPI files are © 3GPP Organizational Partners, all rights reserved, and are **not**
part of this repository. `make fetch-apis` downloads them from a pinned 3GPP Forge commit and
checks their SHA-256 (`api/3gpp/rel-18/PROVENANCE.md`). The Go types generated from them are
build artifacts and are not committed.
