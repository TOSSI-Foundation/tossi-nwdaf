<!-- SPDX-FileCopyrightText: 2026 TOSSI Foundation -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

<p align="center">
  <img src="docs/images/tossi_logo.webp" width="96" alt="TOSSI logo">
</p>

<h1 align="center">TOSSI Core NWDAF</h1>

<p align="center">
  The Network Data Analytics Function of TOSSI Core: load analytics for network functions and slices over the Nnwdaf APIs.
</p>

<p align="center">
  <a href="https://github.com/TOSSI-Foundation/tossi-nwdaf"><b>Source code</b></a>
  &nbsp;·&nbsp;
  <a href="https://github.com/TOSSI-Foundation/TOSSI-CORE">TOSSI Core</a>
  &nbsp;·&nbsp;
  <a href="#limitations">Limitations</a>
  &nbsp;·&nbsp;
  <a href="#build-from-source">Build from source</a>
</p>

## Overview

TOSSI Core NWDAF is a 3GPP Release 18 Network Data Analytics Function, written in Go. It collects data from the
TOSSI Core control plane and user plane, computes analytics, and serves them to other network functions over the
standard Nnwdaf service APIs (TS 29.520). It is built like the other TOSSI Core network functions: one binary
(`nwdaf -cfg <file>`) and one container image. In TOSSI Core it is the submodule `nfs/nwdaf` of
[TOSSI-CORE](https://github.com/TOSSI-Foundation/TOSSI-CORE), and the TOSSI-DEPLOY core chart installs it.

The NWDAF is written by the TOSSI Foundation. It is not based on an upstream network function. Version 0.1.0-dev
(not yet released) provides statistics, not predictions.

## Features

| Area | Description |
|---|---|
| Analytics | `NF_LOAD` statistics for the AMF, SMF, AUSF, UDM, UDR, PCF, NSSF and UPF instances: share of NRF discoveries per NF status, and average and peak of the load the NFs report to the NRF. CPU and memory usage only when a resource budget per NF type is configured. `SLICE_LOAD_LEVEL` per configured S-NSSAI: established PDU sessions as a percentage of a configured capacity. `NSI_LOAD_LEVEL` from the same samples, for slices named by S-NSSAI or `anySlice` |
| Northbound APIs (TS 29.520) | `Nnwdaf_AnalyticsInfo`: `GET .../analytics` for a past or current period. `Nnwdaf_EventsSubscription`: create, modify and delete subscriptions; PERIODIC and THRESHOLD notifications; immediate reports; report limits and monitoring duration; subscriptions kept across restarts |
| Data collection | Namf_EventExposure (registration and connectivity state, UEs per slice), Nsmf_EventExposure (PDU session establishment and release) and Nupf_EventExposure (user plane usage per PDU session), with renewal, recreation and restart recovery. Notifications are counted in memory, not stored |
| NRF | Registration and heartbeat with an NWDAF profile that advertises the served analytics (`nwdafInfo`); discovery every 60 s of the followed NF instances, with their status and reported load |
| Storage | MongoDB (replica set, authentication) or an in-memory store |
| Operations | `/healthz`, `/readyz` and Prometheus `/metrics` (aggregate counters only, plus registered UEs and user plane volume, packets, throughput and sessions per slice); `nwdafctl`, a command-line consumer of the Nnwdaf APIs |

The NWDAF uses features of the TOSSI Core network functions, off by default: the AMF notifies registration and
connectivity state and UEs per slice; the SMF implements Nsmf_EventExposure; the control plane NFs report their load
to the NRF in their heartbeat (`enableNfLoadReport`, `nfLoadCpus`); the UPF's PFCP agent registers at the NRF with
its load and serves Nupf_EventExposure. The NRF is used unmodified.

## How it works

![TOSSI Core NWDAF architecture](assets/architecture.png)

*The NWDAF, the TOSSI Core network functions it uses, and the flows between them. Source:
[assets/architecture.svg](assets/architecture.svg).*

```
1. Collection   AMF, SMF, UPF  --Namf/Nsmf/Nupf_EventExposure notify-->  NWDAF  (counted in memory, not stored)
                AMF, SMF, AUSF, UDM, UDR, PCF, NSSF, UPF
                          --heartbeat with load-->  NRF  <--discovery every 60 s--  NWDAF
2. Computation  the engines compute NF_LOAD, SLICE_LOAD_LEVEL and NSI_LOAD_LEVEL over the requested period
3. Serving      consumer  --Nnwdaf_AnalyticsInfo GET-->  NWDAF  (statistics)
                consumer  --Nnwdaf_EventsSubscription-->  NWDAF  --notifications-->  consumer
```

| Component | Role |
|---|---|
| `service`, `context`, `factory` | Load and check the configuration, keep the inventory of followed NF instances, start and stop every component |
| `nfregistration`, `nfstatus`, `consumer` | Register the NWDAF, send heartbeats, discover the followed NF instances |
| `datacollection`, `callback` | One Event Exposure subscription per followed AMF, SMF and UPF; receive and count notifications; optionally sample pod CPU and memory from the Kubernetes metrics API |
| `analytics` | The analytics registry and the `NF_LOAD`, `SLICE_LOAD_LEVEL` and `NSI_LOAD_LEVEL` engines; `upusage` sums the UPFs' usage reports per slice |
| `analyticsinfo`, `eventssubscription`, `producer` | The Nnwdaf APIs and notifications to each consumer's `notificationURI` |
| `internal/store` | Event Exposure and analytics subscriptions, in MongoDB or in memory |

## Configuration

[config/nwdafcfg.yaml](config/nwdafcfg.yaml) is a commented sample configuration for local development (SBI on port
29520 over plain HTTP). Every key and default is described in `factory/config.go`.

The NWDAF keeps its subscription state in its own authenticated MongoDB, separate from the MongoDB the other network
functions share. [deploy/mongodb-nwdaf/README.md](deploy/mongodb-nwdaf/README.md) describes that deployment. Keep the
MongoDB URL out of the ConfigMap with `mongodb.urlFile` and a Secret.

## Build from source

You need Linux on amd64 and Go 1.26 or later (the image uses Go 1.27.1). `scripts/install-tools.sh` installs the
development tools (golangci-lint, hadolint, reuse, Helm, kubeconform) into your home directory without root and checks
every download; then run `source scripts/devenv.sh`. The module depends on tossi-libs as the sibling checkout
`../tossi-libs`. The first build needs network access to the 3GPP Forge and the Go module proxy.

```sh
make build             # fetch the pinned 3GPP YAMLs, generate the API types, build bin/nwdaf
make lint              # golangci-lint with every build tag
make test              # unit, contract and fake-peer tests, with the race detector
make integration-test  # loopback listeners, TLS and the built binary
make docker-build      # build the container image
make help              # every target
```

`make mongo-test` needs a local `mongod`. `make realnrf-test` and `make compose-test` run the real TOSSI Core NRF image
(and, for the compose suite, the AMF and SMF images) in local containers, and need Docker with those images loaded.
Some tests check timing bounds and can fail on a heavily loaded host; run a failing timing test again on its own
before treating it as a defect.

The 3GPP OpenAPI files are not part of this repository. `make fetch-apis` downloads them from a pinned commit of the
3GPP Forge `5G_APIs` repository and checks their SHA-256 ([api/3gpp/rel-18/PROVENANCE.md](api/3gpp/rel-18/PROVENANCE.md)).
The Go types generated from them with oapi-codegen are build artifacts and are not committed.

## Limitations

- **Statistics only.** No predictions, no confidence values and no UE-level analytics. Analytics other than
  `NF_LOAD`, `SLICE_LOAD_LEVEL` and `NSI_LOAD_LEVEL` are rejected.
- **`NSI_LOAD_LEVEL`** serves the slice by S-NSSAI only: network slice instances (`nsiIds`), `snssais`/`snssaia` and
  the subsets other than `NUM_OF_PDU_SESS_ESTBL` and `EXCEED_LOAD_LEVEL_THR_IND` are refused. A subscription takes
  exactly one `nsiLevelThrds` value. The TS 29.520 features NsiLoad, NsiLoadExt and EneNA are not negotiated.
- **`NF_LOAD`** covers the AMF, SMF, AUSF, UDM, UDR, PCF, NSSF and UPF only, without NF sets. Load average and peak
  need load reporting enabled in the NFs; the value is the NF's own process CPU use as a percentage of `nfLoadCpus`.
  CPU and memory usage against a configured budget have not been validated in a live deployment. NF status shares are
  counted per NRF discovery, not weighted by time.
- **Slice load** is the mean of periodic samples over the requested period, capped at 100. It counts only the sessions
  the SMF reports.
- **Restarts.** Threshold state is kept in memory, so a crossing that still holds is notified again after an NWDAF
  restart. Until stored analytics subscriptions are reloaded after start-up, a PUT or DELETE of one is answered 503.
- **Request checking.** Unsupported request attributes are rejected. No optional `supportedFeatures` are implemented.
- **User plane usage** is exported as Prometheus metrics only, not as an Nnwdaf analytics. A UPF report without an
  S-NSSAI is counted under the slice label `unknown`.
- **Notifications** to consumers have been tested over HTTP/2 without TLS (h2c) only.

## Privacy

Analytics are aggregate: no subscriber identifier (SUPI) appears in analytics results, notifications or metric labels,
and UE-level analytics requests are refused. The Event Exposure notifications from the AMF, SMF and UPF include SUPIs,
GPSIs and UE addresses; they are processed in memory only and never stored. The database holds subscription state
only. The HTTP access log records the request path, not the query string, and configuration errors show the MongoDB
URL with its password redacted.

## Project layout

```text
cmd/nwdafctl/     command-line consumer of the Nnwdaf APIs
analytics/        analytics registry and engines
analyticsinfo/, eventssubscription/, producer/   Nnwdaf APIs and notifications
datacollection/, callback/                       Event Exposure subscriptions and notifications
nfregistration/, nfstatus/, consumer/            NRF registration and discovery
service/, context/, factory/                     start-up, state and configuration
internal/         store and other internal packages
api/              3GPP API provenance and code generation settings
config/           sample configuration
deploy/           the NWDAF's own MongoDB
scripts/          tool install, 3GPP API fetch, test helpers
test/             contract, fake-peer, integration, compose and spec tests
```

## License

Licensed under the Apache License, Version 2.0 (see [LICENSE](LICENSE)). `.golangci.yml` and
`.pre-commit-config.yaml` are derived from the SD-Core AMF (Intel Corporation, Apache-2.0); this notice and the
3GPP material notice are in [NOTICE.txt](NOTICE.txt). The 3GPP OpenAPI files are (c) 3GPP Organizational Partners,
all rights reserved, and are not part of this repository. The repository follows the REUSE specification.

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
| [MongoDB Go driver v2](https://go.mongodb.org/mongo-driver/v2) | Subscription store | Apache-2.0 |
| [Prometheus Go client](https://github.com/prometheus/client_golang) | Metrics | Apache-2.0 |
| [urfave/cli](https://github.com/urfave/cli) | Command line | MIT |
| [zap](https://go.uber.org/zap) | Logging | MIT |
| [google/uuid](https://github.com/google/uuid) | NF instance and subscription IDs | BSD-3-Clause |
| [go-yaml v4](https://go.yaml.in/yaml/v4) | Configuration files | Apache-2.0, MIT |
| 3GPP TS 23.288 | Architecture enhancements for 5G System to support network data analytics services | Specification |
| 3GPP TS 29.520 | Network Data Analytics Services (Nnwdaf) | Specification |
| 3GPP TS 29.518 | Access and Mobility Management services (Namf_EventExposure) | Specification |
| 3GPP TS 29.508 | Session Management Event Exposure service (Nsmf_EventExposure) | Specification |
| 3GPP TS 29.564 | User Plane Function services (Nupf_EventExposure) | Specification |
| 3GPP TS 29.510 | Network function repository services (Nnrf) | Specification |
