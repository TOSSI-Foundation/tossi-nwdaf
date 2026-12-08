<!-- SPDX-FileCopyrightText: 2026 TOSSI Foundation -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

<p align="center">
  <img src="docs/images/tossi_logo.webp" width="96" alt="TOSSI logo">
</p>

<h1 align="center">TOSSI Core NWDAF</h1>

<p align="center">
  The Network Data Analytics Function of TOSSI Core: aggregate analytics, predictions and a model training function, on the 3GPP Nnwdaf APIs.
</p>

<p align="center">
  <a href="https://tossi.org/docs/"><b>Documentation</b></a>
  &nbsp;·&nbsp;
  <a href="https://github.com/TOSSI-Foundation/TOSSI-CORE">TOSSI Core</a>
  &nbsp;·&nbsp;
  <a href="#building-and-testing">Build from source</a>
</p>

## Overview

TOSSI Core NWDAF is a Network Data Analytics Function for [TOSSI Core](https://github.com/TOSSI-Foundation/TOSSI-CORE),
written in Go and based on 3GPP Release 18 (TS 23.288 and TS 29.520). It collects data from the TOSSI Core network
functions, computes aggregate network analytics and serves them to other network functions over the standard Nnwdaf
service APIs. A companion Model Training Logical Function (MTLF), written in Python, trains prediction models from the
NWDAF's history and provides them to the NWDAF.

The NWDAF runs like the other TOSSI Core network functions: one binary (`nwdaf -cfg <file>`) and one container image.
It registers at the NRF, discovers the network functions it follows, subscribes to their Event Exposure services and
scrapes their Prometheus endpoints. From these inputs it builds a one-minute aggregate history, answers analytics
requests and notifies subscribed consumers.

| Item | Value |
|---|---|
| Version | 2.0.0-rc1 (see [`VERSION`](VERSION)) |
| Go module | `github.com/TOSSI-Foundation/tossi-nwdaf` |
| SBI | Nnwdaf APIs on port 29520 |
| Operations | `/healthz`, `/readyz` and `/metrics` on port 9089 |
| Licence | Apache-2.0 |

The project has three goals:

- serve standard Nnwdaf analytics from real TOSSI Core inputs, with the 3GPP request and notification formats;
- keep every stored and exported value aggregate, with no subscriber identity in the database, logs, metrics or
  analytics results;
- use a trained prediction model only where it beats a simple statistical baseline.

## Key capabilities

- **Nnwdaf APIs** (TS 29.520): `Nnwdaf_AnalyticsInfo`, `Nnwdaf_EventsSubscription` and, for the
  MTLF, `Nnwdaf_MLModelMonitor`.
- **Five Analytics IDs**: `NF_LOAD`, `SLICE_LOAD_LEVEL`, `NSI_LOAD_LEVEL`,
  `NETWORK_PERFORMANCE` and `ABNORMAL_BEHAVIOUR`, each enabled per deployment in
  `analytics.engines`.
- **Statistics and predictions**: a seasonal-naive baseline by default, or an MTLF model up to
  the horizon it was validated for.
- **Analytics accuracy**: `accuReq`, accuracy information with notifications or every
  `accuPeriod`, and consumer pause and resume.
- **Data collection**: Namf, Nsmf and Nupf Event Exposure subscriptions with renewal and restart
  recovery, NF load from the NRF, Prometheus scrapes of the NF and metricfunc endpoints, optional
  pod CPU and memory from the Kubernetes metrics API, and RAN performance data from a RAN PM
  adapter.
- **Storage**: MongoDB (replica set with authentication) or an in-memory store.
- **Operations**: `/healthz`, `/readyz`, Prometheus `/metrics`, the `nwdafctl` command-line
  consumer and `nwdaf export-history`.

## Analytics services

The NWDAF serves the Analytics IDs below. Each one is served only when it is listed in
`analytics.engines`. The NWDAF advertises the served analytics in its NRF profile (`nwdafInfo`)
and rejects requests for any other analytics.

| Analytics ID | What it provides | Main data sources | Statistics | Predictions |
|---|---|---|---|---|
| `NF_LOAD` | Status share and average and peak load of the AMF, SMF, AUSF, UDM, UDR, PCF, NSSF and UPF instances; CPU and memory usage when a resource budget per NF type is configured | NRF discovery and the load the NFs report in their NRF heartbeat; optionally the Kubernetes metrics API | Yes | Yes |
| `SLICE_LOAD_LEVEL` | Load level of each configured S-NSSAI: established PDU sessions as a percentage of a configured capacity. Requested as `LOAD_LEVEL_INFORMATION` in Nnwdaf_AnalyticsInfo | Nsmf_EventExposure PDU session events | Yes | Yes |
| `NSI_LOAD_LEVEL` | The same load level for slices named by S-NSSAI (`nsiIdInfos`) or `anySlice`, with established PDU sessions, registered UEs and threshold crossing indications | Nsmf_EventExposure; Namf_EventExposure (UEs per slice) | Yes | Yes |
| `NETWORK_PERFORMANCE` | `NUM_OF_UE`: UEs per configured tracking area. `GNB_ACTIVE_RATIO` and `HO_SUCC_RATIO` per tracking area when a RAN PM source is configured | Namf_EventExposure `UES_IN_AREA_REPORT`; the RAN PM adapter for the RAN types | Yes | `NUM_OF_UE` |
| `ABNORMAL_BEHAVIOUR` | `PING_PONG_ACROSS_CELLS` for any UE in a tracking area: the share of observed UEs that moved back and forth between cells, with its trend. Experimental; off unless configured | Namf_EventExposure `LOCATION_REPORT` | Yes | No |

### Nnwdaf APIs

| Service | Operations | Used by |
|---|---|---|
| `Nnwdaf_AnalyticsInfo` | `GET {apiRoot}/nnwdaf-analyticsinfo/v1/analytics?event-id=...` with the TS 29.520 query parameters (`ana-req`, `event-filter`, `tgt-ue`, `supported-features`). A past target period returns statistics; a future one returns predictions | Any NF or AF; `nwdafctl analytics` |
| `Nnwdaf_EventsSubscription` | Create, modify and delete subscriptions; PERIODIC and THRESHOLD reporting, immediate reports, report limits, monitoring duration and `offsetPeriod` for predictions. Notifications go to the consumer's `notificationURI`. Subscriptions are kept in the store across restarts | Any NF or AF; `nwdafctl subscribe` |
| `Nnwdaf_MLModelMonitor` | The MTLF that provided a model subscribes to the accuracy the NWDAF measures for it | The MTLF |

The NWDAF negotiates the features NfLoad, NetworkPerformance, NsiLoad, EneNA, NsiLoadExt and
AnalyticsAccuracy, plus AbnormalBehaviour when that analytics is configured. Consumers find the
NWDAF through NRF discovery (services `nnwdaf-analyticsinfo` and `nnwdaf-eventssubscription`)
or use its address directly.

For example, AMF and SMF load statistics for a 15-minute period:

```sh
go build -o bin/nwdafctl ./cmd/nwdafctl
bin/nwdafctl -nwdaf https://nwdaf:29520 analytics -event-id NF_LOAD \
  -q 'ana-req={"startTs":"2026-12-01T10:00:00Z","endTs":"2026-12-01T10:15:00Z"}' \
  -q 'event-filter={"nfTypes":["AMF","SMF"]}'
```

### What is not an Analytics ID

Some parts of the NWDAF produce data that is not served as an Nnwdaf analytics:

- **Collectors and adapters** (Event Exposure, NRF load, core KPI scrape, RAN PM, Kubernetes
  metrics) feed the engines and the history.
- **Anomaly detection** scores the aggregate history series and reports the scores as Prometheus
  gauges and log lines. It is not a 3GPP analytics and has no Nnwdaf event.
- **Per-slice Prometheus metrics** on port 9089: `nwdaf_slice_registered_ues` from the AMF, and
  the user-plane bytes, packets, throughput and sessions the UPFs report
  (`nwdaf_slice_user_plane_*`).

## Architecture

![tossi-nwdaf architecture](assets/architecture.png)

*The NWDAF, the TossiCore network functions it uses, and the flows between them. Source:
[`assets/architecture.svg`](assets/architecture.svg).*

| Component | Packages | Role |
|---|---|---|
| NWDAF core | `service`, `context`, `factory` | Loads and validates the configuration, keeps the inventory of followed NF instances, and starts and stops the components in order. |
| NRF client | `nfregistration`, `nfstatus`, `consumer` | Registers the NWDAF with an `nwdafInfo` that lists the served analytics, sends heartbeats, and discovers the followed NF instances every 60 s with their status and reported load. |
| Data collection | `datacollection`, `callback` | Holds one Event Exposure subscription per followed AMF, SMF and UPF instance, receives and counts the notifications, scrapes the core KPI and RAN PM sources, and recovers after a restart. |
| Analytics registry and engines | `analytics/...` | The registry tells the services which analytics are configured. One engine per Analytics ID computes statistics; `analytics/forecast` predicts; `analytics/accuracy` compares predictions with the later statistics. |
| History | `analytics/series`, `internal/history` | One-minute aggregate series (`agg_series`) for statistics, predictions and model training. Each point is checked for UE identifiers before it is written. |
| ML inference | `mlmodel`, `mlmodelmonitor` | Installs and runs the models the MTLF provides (Nnwdaf_MLModelProvision consumer) and serves Nnwdaf_MLModelMonitor. |
| Northbound services | `analyticsinfo`, `eventssubscription`, `producer` | The Nnwdaf APIs: answer requests, manage subscriptions and send notifications. |
| Store | `internal/store` | Subscriptions, history, accuracy and model state, in MongoDB or in memory. |
| MTLF | `mtlf/` | Separate Python service: trains models from `agg_series`, gates them against the baseline and provides them over Nnwdaf_MLModelProvision. |
| RAN PM adapter | `cmd/ran-pm-adapter` | Separate binary: reads gNB metrics and serves per-cell one-minute aggregates over a JSON API. |

The processing flow:

```
1. Collection   AMF, SMF, UPF  --Namf/Nsmf/Nupf_EventExposure notifications-->  NWDAF
                AMF, SMF, AUSF, UDM, UDR, PCF, NSSF, UPF  --heartbeat with load-->  NRF
                NRF  <--discovery every 60 s--  NWDAF
                NF and metricfunc /metrics  <--scrape--  NWDAF
2. Computation  the engines compute statistics for the requested period, or predict it
                from the one-minute history
3. Serving      consumer  --Nnwdaf_AnalyticsInfo GET-->  NWDAF
                consumer  --Nnwdaf_EventsSubscription-->  NWDAF  --notifications-->  consumer
```

## Data collection

| Source | What the NWDAF uses | Interface |
|---|---|---|
| AMF | Registration and connectivity state, UEs per slice and per tracking area, location reports | Namf_EventExposure subscriptions |
| SMF | PDU session establishment and release | Nsmf_EventExposure subscriptions |
| UPF | User-plane usage per PDU session, summed per slice | Nupf_EventExposure, served by the TOSSI Core UPF pfcp agent |
| NRF | NF instances, status and the load each NF reports in its heartbeat | Nnrf_NFManagement, Nnrf_NFDiscovery |
| NF `/metrics` | Aggregate counters (registrations, sessions, SBI request durations) | Prometheus scrape (core KPI collector) |
| metricfunc `/metrics` | Aggregate gauges | Prometheus scrape (core KPI collector) |
| Kubernetes metrics API | Pod CPU and memory of the NFs (optional) | `metrics.k8s.io` |
| RAN PM adapter | Per-cell aggregates for the RAN `NETWORK_PERFORMANCE` types (optional) | HTTP JSON |

**Kafka.** In TOSSI Core the SMF publishes its events to Kafka; metricfunc consumes them and
exposes aggregate metrics on its `/metrics` endpoint. The NWDAF reads those metrics through its
core KPI scrape. The NWDAF itself neither produces to nor consumes from Kafka.

Event Exposure notifications are checked, decoded and counted in memory, and are not stored.
Only allow-listed aggregate labels are taken from the Prometheus scrapes.

The Event Exposure services and the load in the NRF heartbeat that the NWDAF uses are part of the TOSSI Core network
functions ([tossi-amf](https://github.com/TOSSI-Foundation/tossi-amf), [tossi-smf](https://github.com/TOSSI-Foundation/tossi-smf),
[tossi-upf](https://github.com/TOSSI-Foundation/tossi-upf) and the other NF repositories).

## Machine learning and predictions

Predictions are off unless `analytics.prediction.enabled` is set, and they need the history
(`analytics.history.enabled`).

- **Baseline.** A seasonal-naive forecast answers every prediction request for which no
  validated model exists.
- **MTLF models.** The MTLF trains Holt-Winters models from `agg_series`. A model must beat the
  baseline in a backtest and pass the strict promotion gate before it can be promoted, and
  promotion is a manual step unless the MTLF runs with `--auto-promote`. With `--gbt` the MTLF
  also trains and backtests gradient-boosted quantile tree models, but the strict gate checks
  Holt-Winters only, so a GBT candidate is refused and not served. The NWDAF itself can run both
  model types.
- **Provisioning.** The NWDAF subscribes to the MTLF over Nnwdaf_MLModelProvision, fetches the
  model artefact and checks its SHA-256 digest before installing it.
- **Horizon.** A model is used only up to the horizon it was validated for. Beyond it, the
  baseline answers.
- **Monitoring.** The NWDAF measures the accuracy of every model it uses and suspends a model
  that falls behind the baseline. The MTLF subscribes to that accuracy over
  Nnwdaf_MLModelMonitor and retrains a model whose accuracy drops below its threshold.

Predictions are available for `NF_LOAD`, `SLICE_LOAD_LEVEL`, `NSI_LOAD_LEVEL` and
`NETWORK_PERFORMANCE` (`NUM_OF_UE`). Training and promotion run in the MTLF container:

```sh
python -m nwdaf_mtlf.train --mongo-url-file /etc/nwdaf/mongodb/url --registry /data/registry
python -m nwdaf_mtlf.promote --registry /data/registry --key NF_LOAD/AMF/load_mean --sha <sha256> --by <name>
```

## Building and testing

### Prerequisites

- Linux on amd64 and Go 1.27.4 (`go.mod` requires Go 1.27 or later).
- Network access to the 3GPP Forge and the Go module proxy for the first build.
- Docker for the image builds and the container-based tests.
- Python 3.12 for the MTLF.

`scripts/install-tools.sh` installs golangci-lint, hadolint, reuse, Helm and kubeconform into
your home directory, without root and with every download checked:

```sh
scripts/install-tools.sh
source scripts/devenv.sh
```

### Build

```sh
make build         # fetch the pinned 3GPP YAMLs, generate the API types, build bin/nwdaf
make docker-build  # build the NWDAF container image
docker build -t nwdaf-mtlf:2.0.0-rc1 -f mtlf/Dockerfile mtlf   # build the MTLF image
make help          # list every target
```

`make docker-build` takes `DOCKER_REGISTRY` and `DOCKER_TAG`, for example
`make docker-build DOCKER_REGISTRY=registry.example.org/ DOCKER_TAG=2.0.0-rc1`. Without Docker
BuildKit, add `DOCKER_BUILDKIT=0`.

### Tests

The MTLF tests need a Python environment:

```sh
python3 -m venv build/mtlf-venv
build/mtlf-venv/bin/pip install -r mtlf/requirements.txt pytest
```

| Command | What it runs | Needs |
|---|---|---|
| `make test` | Unit, contract and fake-peer tests with the race detector | Go |
| `make integration-test` | Loopback listeners, TLS and the built binary | Go |
| `make lint` | golangci-lint with every build tag | golangci-lint |
| `make mtlf-test` | MTLF tests (pytest) | `MTLF_PY` (default `build/mtlf-venv/bin/python`) |
| `make mtlf-interop-test` | Nnwdaf_MLModelMonitor between the NWDAF service and the MTLF | `MTLF_PY` |
| `make sdcore-decode-test` | The NWDAF's NRF requests decoded with the TossiCore NRF model library | Go |
| `make mongo-test` | MongoDB store tests against temporary local replica sets | `mongod` in `PATH` |
| `make realnrf-test` | NRF interoperability with the real TossiCore NRF image on loopback | Docker and the NRF image |
| `make compose-test` | Compose suite with the real NRF and the AMF and SMF images | Docker and the `COMPOSE_*_IMAGE` images |
| `make check` | gofmt, lint, hadolint and REUSE | the tools above |

Some tests check timing bounds and can fail on a heavily loaded host; run a failing timing test
again on its own before treating it as a defect. The MongoDB tests mark a timing check as
skipped (`INCONCLUSIVE`) when the host stalls too long to judge it.

**ML lifecycle runs.** `test/compose/ml_lifecycle.py` runs the NWDAF and MTLF images with
MongoDB and the real TossiCore NRF in containers on a private Docker network, with generated
history and `test/compose/nwdafcfg-ml.yaml` as the NWDAF configuration. It checks training,
gating, provisioning, inference, accuracy monitoring and retraining through the real
interfaces. It needs Docker, and the `mongo:8.0.13`, TossiCore NRF, NWDAF and MTLF images in the
local Docker store:

```sh
ML_NWDAF_IMAGE=<nwdaf image> ML_MTLF_IMAGE=<mtlf image> \
  build/mtlf-venv/bin/python -I test/compose/ml_lifecycle.py <output dir> basic   # or drift, gbt
```

**Older MTLF compatibility.** `TestMixedNewNWDAFOldMTLF` in
`test/integration/mtlf_mixed_interop_test.go` checks this NWDAF against an MTLF version without
model registrations, leases and revocation. It is skipped unless `MTLF_PY` and `MTLF_SRC` (the
`mtlf` directory of that older version) are set:

```sh
make generate
MTLF_PY=$PWD/build/mtlf-venv/bin/python MTLF_SRC=<older mtlf directory> \
  go test -count=1 -tags 'integration mtlfinterop' -run TestMixedNewNWDAFOldMTLF ./test/integration/
```

## Deployment

TOSSI Core is deployed with TOSSI-DEPLOY, which installs the NWDAF together with the other network functions. This
repository holds the material the NWDAF needs on its own:

1. **Database.** The NWDAF keeps its state in its own MongoDB with its own credentials. Deploy it and its URL Secret
   as described in [`deploy/mongodb-nwdaf/README.md`](deploy/mongodb-nwdaf/README.md).
2. **MTLF (optional, needed only for trained models).** Provision the MTLF's read-only MongoDB user
   ([`deploy/mtlf/mongodb/README.md`](deploy/mtlf/mongodb/README.md)), apply `deploy/mtlf/mongodb-access.yaml` and
   `deploy/mtlf/mtlf.yaml`, and set `analytics.prediction.mtlf.apiRoot` in the NWDAF configuration. As shipped,
   training is paused and promotion is manual; the NWDAF answers predictions with its statistical baseline until a
   model is validated.

## Configuration and operation

[`config/nwdafcfg.yaml`](config/nwdafcfg.yaml) is a commented sample configuration for a local
run. Every setting is defined, with its validation, in `factory/config.go` and
`factory/validate.go`. The main sections:

| Setting | Purpose |
|---|---|
| `sbi`, `sbiClient` | SBI address, port 29520 and scheme; client settings, including an optional client certificate for mutual TLS with the MTLF |
| `nrfUri`, `nrf` | NRF address, reconciliation interval and status subscriptions |
| `mongodb` | MongoDB URL (or `urlFile` from a Secret); with `mongodb.enabled: false`, the in-memory store |
| `dataCollection` | Event Exposure, NRF load, core KPI scrape (`coreKpi`), RAN PM (`ranPm`) and resource metrics |
| `analytics.engines` | The Analytics IDs to serve |
| `analytics.history`, `analytics.prediction` | History interval and retention; predictions and the MTLF address |
| `analytics.networkPerformance`, `analytics.anomaly` | RAN node mapping for the RAN types; anomaly detection |
| `metricsPort` | Operations port (9089) |

Operational endpoints and commands:

| Endpoint or command | Purpose |
|---|---|
| `GET :9089/healthz`, `GET :9089/readyz` | Liveness and readiness |
| `GET :9089/metrics` | Prometheus metrics (aggregate counters and gauges) |
| `nwdafctl subscribe -f sub.json` | Create an analytics subscription |
| `nwdafctl analytics -event-id <ID>` | Request analytics |
| `nwdafctl listen -addr :8090` | Receive and print notifications |
| `nwdafctl -nrf <NRF apiRoot> discover` | Find NWDAF instances at the NRF |
| `nwdaf export-history -cfg <file> -series <name>` | Export the one-minute aggregates of one series as JSON Lines or CSV |
| `ran-pm-adapter -ws <gNB WebSocket URL>` | Run the RAN PM adapter; it serves its records, `/healthz` and `/metrics` on `:9095` |

## Privacy and security

- **Aggregates only.** No subscriber identifier (SUPI, GPSI, PEI or UE address) appears in
  analytics results, notifications, metric labels, logs or the database. UE-level analytics
  requests are refused.
- **Event Exposure input.** The notifications from the AMF, SMF and UPF include subscriber
  identities. They are processed in memory and discarded once counted.
- **History.** Every history point is checked for UE identifiers before it is written.
- **RAN data.** The RAN PM adapter releases a per-UE-derived value only from a scheduler report
  with at least 5 UEs, and the NWDAF checks this again.
- **ABNORMAL_BEHAVIOUR** releases a window only with at least 5 affected and 5 unaffected UEs.
- **Transport.** The Helm deployment serves the SBI over TLS. The optional client certificate
  is presented to the configured MTLF only.
- **Credentials.** Keep the MongoDB URL in a Secret (`mongodb.urlFile`). The access log records
  the request path without the query string. The MTLF uses its own MongoDB user, which can only
  read `agg_series`, and refuses to start with broader credentials.

## Project layout

| Path | Content |
|---|---|
| `analytics/`, `analyticsinfo/`, `eventssubscription/`, `producer/` | Analytics engines and the Nnwdaf services |
| `datacollection/`, `callback/`, `consumer/`, `nfregistration/`, `nfstatus/` | Data collection and NRF integration |
| `mlmodel/`, `mlmodelmonitor/` | Model provisioning client and Nnwdaf_MLModelMonitor |
| `internal/` | Store, history, SBI server and client, the `nwdafctl` implementation |
| `cmd/nwdafctl`, `cmd/ran-pm-adapter` | Command-line consumer and RAN PM adapter |
| `mtlf/` | The MTLF (Python): service, training, tests and Dockerfile |
| `config/nwdafcfg.yaml` | Commented sample configuration |
| `deploy/` | The NWDAF's MongoDB and the MTLF manifests |
| `api/3gpp/rel-18/` | Pinned list and checksums of the 3GPP OpenAPI files, downloaded at build time |
| `test/` | Contract, integration, fake-peer, MongoDB and compose tests |
| `scripts/` | Tool installation, developer environment and test helpers |

## License

Licensed under the Apache License, Version 2.0 (see [LICENSE](LICENSE) and [NOTICE.txt](NOTICE.txt)). The project
follows the [REUSE](https://reuse.software) specification. The 3GPP OpenAPI files are (c) 3GPP Organizational Partners
and are not part of this repository: `make fetch-apis` downloads them from a pinned 3GPP Forge commit and checks their
SHA-256 ([`api/3gpp/rel-18/PROVENANCE.md`](api/3gpp/rel-18/PROVENANCE.md)). The Go types generated from them are build
artifacts and are not committed.

## References

| Project | Use in this repository | Licence |
|---|---|---|
| [tossi-libs](https://github.com/TOSSI-Foundation/tossi-libs) | Shared Go library of TOSSI Core (logging, HTTP/2, MongoDB helpers) | Apache-2.0 |
| [tossi-amf](https://github.com/TOSSI-Foundation/tossi-amf), [tossi-smf](https://github.com/TOSSI-Foundation/tossi-smf), [tossi-upf](https://github.com/TOSSI-Foundation/tossi-upf), [tossi-nrf](https://github.com/TOSSI-Foundation/tossi-nrf) | Data sources and NRF of the NWDAF | Apache-2.0 |
| [SD-Core AMF](https://github.com/omec-project/amf) | Source of `.golangci.yml` and `.pre-commit-config.yaml` | Apache-2.0 |
| [3GPP Forge 5G_APIs](https://forge.3gpp.org/rep/all/5G_APIs) | Release 18 OpenAPI files, fetched at build time | (c) 3GPP Organizational Partners |
| [oapi-codegen](https://github.com/oapi-codegen/oapi-codegen), [runtime](https://github.com/oapi-codegen/runtime) | Go types generated from the 3GPP OpenAPI files | Apache-2.0 |
| [kin-openapi](https://github.com/getkin/kin-openapi) | OpenAPI schema checks in the contract and spec tests | MIT |
| [Gin](https://github.com/gin-gonic/gin) | SBI HTTP server | MIT |
| [MongoDB Go driver v2](https://go.mongodb.org/mongo-driver/v2) | Subscription, history, accuracy and model store | Apache-2.0 |
| [Prometheus Go client](https://github.com/prometheus/client_golang) | Metrics | Apache-2.0 |
| [urfave/cli](https://github.com/urfave/cli) | Command line | MIT |
| [zap](https://go.uber.org/zap) | Logging | MIT |
| [Prometheus client_model and common](https://github.com/prometheus/common) | Parsing the scraped NF and metricfunc metrics | Apache-2.0 |
| [google/uuid](https://github.com/google/uuid) | NF instance and subscription IDs | BSD-3-Clause |
| [go-yaml v4](https://go.yaml.in/yaml/v4) | Configuration files | Apache-2.0, MIT |
| [NumPy](https://numpy.org) | MTLF model training | BSD-3-Clause |
| [PyMongo](https://github.com/mongodb/mongo-python-driver) | MTLF access to the history (`agg_series`) | Apache-2.0 |
| [Hypercorn](https://github.com/pgjones/hypercorn) | MTLF HTTP/2 server (Nnwdaf_MLModelProvision) | MIT |
| [OCUDU](https://gitlab.com/ocudu/ocudu) gNB metrics | Input of the RAN PM adapter (`cmd/ran-pm-adapter`) | BSD-3-Clause-Open-MPI |
| 3GPP TS 23.288 | Architecture enhancements for 5G System to support network data analytics services | Specification |
| 3GPP TS 29.520 | Network Data Analytics Services (Nnwdaf) | Specification |
| 3GPP TS 29.518 | Access and Mobility Management services (Namf_EventExposure) | Specification |
| 3GPP TS 29.508 | Session Management Event Exposure service (Nsmf_EventExposure) | Specification |
| 3GPP TS 29.564 | User Plane Function services (Nupf_EventExposure) | Specification |
| 3GPP TS 29.500 | Technical realization of the service based architecture (SBI problem causes) | Specification |
| 3GPP TS 29.510 | Network function repository services (Nnrf) | Specification |
