<!--
SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
SPDX-License-Identifier: Apache-2.0
-->

# NWDAF in the SD-Core Helm chart

The NWDAF is added to SD-Core's `5g-control-plane` chart by the patches in this directory. No
fork of the chart is needed: the patches apply to recorded upstream versions, and everything
they add is off unless `config.nwdaf.deploy` is true. `make helm-check` checks them offline.

## Files

| Path | Content |
|---|---|
| `patches/0001-5g-control-plane-add-nwdaf.patch` | the chart changes for `sdcore-helm-charts` `main` (values, four new templates, two shared lists). The NWDAF's `nwdafcfg.yaml` sets `nrf.statusSubscriptions: false` explicitly, and `make helm-check` asserts it (see below) |
| `patches/0002-cnti-nwdaf-cpu-request.patch` | CPU request for the chart repository's CNTi CI job |
| `patches/0003-5g-control-plane-nf-image-override.patch` | an optional full image reference per control-plane NF (`config.<nf>.image` for the AMF, SMF, AUSF, UDM, UDR, PCF and NSSF), like `config.nwdaf.image`; unset, the chart renders as before |
| `patches/v5.0.0/0001-5g-control-plane-add-nwdaf.patch` | the same NWDAF objects for the published chart `sd-core` 5.0.0, the version Aether OnRamp installs by default; see [5.0.0 port](#500-port) |
| `patches/v5.0.0/0002-5g-control-plane-nf-image-override.patch` | `config.<nf>.image` for the 5.0.0 chart, as `patches/0003` |
| `patches/v5.0.0/0003-bess-upf-nrf-registration.patch` | the UPF in the 5.0.0 `bess-upf` chart: `config.upf.pfcpImage` (a full image reference for the pfcp-agent) and `config.upf.nrfCaSecret` (a CA Secret mounted at `/etc/upf/nrf-ca`), for the UPF image with NRF registration and Nupf_EventExposure; unset, the UPF renders as before |
| `postrender-pin-annotation.sh` | a Helm post-renderer that pins one annotation to its live value, for an NWDAF-only upgrade of a 5.0.0 release |
| `values-nwdaf-dev.yaml` | overlay that turns the NWDAF on in an `sd-core` release, with debug logging |
| `values-nwdaf-lab-dedicated-mongodb.yaml` | the NWDAF uses the dedicated, authenticated MongoDB of `deploy/mongodb-nwdaf` through a mounted Secret (recommended) |
| `values-nwdaf-lab-memstore.yaml` | the NWDAF keeps its state in memory only, for isolated tests |
| `../sdcore/values.yaml` | the full set for an sd-core 5.0.0 release: patched NF images with load reporting, the NWDAF with AMF, SMF and UPF collection and the analytics engines ([README](../sdcore/README.md)) |
| `prepare-chart.sh` | builds the trees `make helm-check` checks (see [Validation](#validation)) |
| `../upstream.env` | upstream commits, subchart checksums, Kubernetes version and schema pins |
| `../../test/helmchart/` | the checks (Go tests, build tag `helm`) |
| `../onramp/` | the Aether OnRamp side ([README](../onramp/README.md)) |

Base of `patches/0001`, `0002` and `0003`: `omec-project/sdcore-helm-charts` `b0a5c606` (`main`,
repository VERSION 5.1.0-dev). Apply them in a checkout of that commit:

```sh
git apply /path/to/sdcore-nwdaf/deploy/helm/patches/*.patch
```

They do not apply to the `v5.0.0` tag: `values.yaml` has changed since, and the CNTi
configuration did not exist yet. For 5.0.0 use the port.

### 5.0.0 port

`patches/v5.0.0/0001-5g-control-plane-add-nwdaf.patch` applies to the published package
`sd-core-5.0.0.tgz` (`5g-control-plane` 4.2.8; package SHA-256 `92212f85…f596`, the chart
Aether OnRamp `c01b508` installs). Unpack it and run `patch -p1 < <patch>` in
`sd-core/charts` (`git apply` also works outside a Git working tree). It adds the same NWDAF
objects as `patches/0001`, with three differences:

- the `images.tags` context is the 5.0.0 one;
- `config.logger` is left alone. It is embedded in every NF's ConfigMap, so adding `NWDAF`
  there would change all of them. `nwdafcfg.yaml` carries its own `logger` section instead,
  and the chart then does not copy `config.logger` in;
- `config.nwdaf.imagePullPolicy` (default `""`, meaning `images.pullPolicy`). Set it to
  `Never` for an image imported into the node's container runtime rather than pulled from a
  registry. It is not in `patches/0001`.

`patches/v5.0.0/0002-5g-control-plane-nf-image-override.patch` applies on top of it in the same
directory and adds `config.<nf>.image`.
`patches/v5.0.0/0003-bess-upf-nrf-registration.patch` also applies there; the `nrf` and `nupf_ee`
sections of the UPF configuration are values only (see `deploy/sdcore/values.yaml`).

Both NWDAF patches carry `config.nwdaf.mongodbUrlSecret`, the read-only mount of the MongoDB URL
Secret at `/etc/nwdaf/mongodb`. **It is required** (D-ALL-7 P1, defect N5): with the NWDAF
deployed and a store enabled, the chart refuses to render without it, so that the NWDAF's store is
its own database with its own credentials (`deploy/mongodb-nwdaf`), not SD-Core's shared MongoDB.
`config.nwdaf.allowSharedMongodb: true` lifts the refusal for development (`values-nwdaf-dev.yaml`
sets it). An NWDAF with `mongodb.enabled: false` (no store) needs neither. `make helm-check` does not render the 5.0.0 port; check an
upgrade with a server-side dry run (`helm upgrade --dry-run=server`) against the release first.

**Kafka checksum on a 5.0.0 release.** On sd-core 5.0.0, every `helm upgrade` renders a new
`checksum/secret` pod annotation for the Bitnami Kafka StatefulSet, even with the unpatched
chart and unchanged values, while the Kafka Secret itself stays unchanged. Applying it would
restart `kafka-controller-0`. `postrender-pin-annotation.sh` keeps the live value, so an
NWDAF-only upgrade changes only the NWDAF objects. The next unrelated upgrade of that release
meets the same one-time change.

## Chart changes

Everything is in `5g-control-plane` and is off unless `config.nwdaf.deploy` is true.

| File | Change |
|---|---|
| `values.yaml` | `images.tags.nwdaf: 5gc-nwdaf:0.1.0-dev`; `resources.nwdaf` (1 CPU, 1 Gi, like `webui` and `metricfunc`); `config.logger.NWDAF`; `config.nwdaf` with `deploy: false`, `image: ""`, `serviceType`, `prometheus.port: 9089`, `sbi.port: 29520` and `cfgFiles.nwdafcfg.yaml` |
| `templates/deployment-nwdaf.yaml` (new) | from `deployment-pcf.yaml`, with three differences: `strategy: Recreate`, probes written inline, and the optional `config.nwdaf.image` |
| `templates/configmap-nwdaf.yaml` (new) | from `configmap-pcf.yaml`: run script plus `nwdafcfg.yaml`, with the keys below filled in |
| `templates/bin/_nwdaf-run.sh.tpl` (new) | from `_pcf-run.sh.tpl`: copy `/opt/nwdafcfg.yaml` to `/tmp`, then `exec env GOTRACEBACK=crash nwdaf -cfg /tmp/nwdafcfg.yaml` |
| `templates/service-nwdaf.yaml` (new) | from `service-pcf.yaml`: ports `prometheus-exporter` (9089) and `sbi` (29520), NodePort and `externalIp` handling |
| `templates/secret-certs.yaml` | an `nwdaf-certs` block, copied from the PCF block |
| `templates/servicemonitor.yaml` | `nwdaf` in the `$monitors` list |
| `.github/cnti/cnti-testsuite.yaml` | `--set 5g-control-plane.resources.nwdaf.requests.cpu=200m` |

**Why `nrf.statusSubscriptions: false`.** With NRF status subscriptions on, an NWDAF that
stops without unsubscribing leaves its subscriptions in the SD-Core NRF (v3.1.2), which does not
expire them; every later AMF or SMF registration is then answered 500 `NOTIFICATION_ERROR`
while the NRF tries to notify the gone NWDAF. Producer discovery every
60 s does not have that failure mode, so the chart keeps the subscriptions off.

### Keys the chart adds to `nwdafcfg.yaml`

Each is added only when absent from `config.nwdaf.cfgFiles."nwdafcfg.yaml"`, as for the
other network functions.

| Key | Value | Why |
|---|---|---|
| `logger` | `config.logger` | as every NF |
| `configuration.sbi.port` | `config.nwdaf.sbi.port` | the Service and the startup probe use it |
| `configuration.metricsPort` | `config.nwdaf.prometheus.port` | the Service and the liveness and readiness probes use it |
| `configuration.sbi.registerIPv4` | `nwdaf.<release namespace>.svc.<config.certs.clusterDomain>`, or `nwdaf.<namespace>.svc` when the cluster domain is empty | the NWDAF advertises it in its NRF profile and requires a dotted FQDN (TS 29.571 `Fqdn`); it is one of the names in the `nwdaf-certs` certificate |
| `configuration.mongodb` | `name: nwdaf`, `url: config.mongodb.url` | the NWDAF keeps its own database; `config.mongodb.name` (`aether`) is not used |

If `nwdafcfg.yaml` sets `sbi.port` or `metricsPort` to a value different from the Service's,
rendering fails with a message, rather than producing probes that check the wrong port.

### Deviations from the PCF pattern, and why

| Deviation | Reason |
|---|---|
| `strategy: Recreate` | The NWDAF registers under a stable NF instance ID and deregisters on SIGTERM. In a rolling update the old pod's deregistration would remove the new pod's registration. No other NF sets a strategy. |
| Probes inline instead of the `5g-control-plane.probes` helper | The helper checks a TCP port for readiness, and only the liveness handler can be replaced. The NWDAF uses startup = TCP on the SBI port, liveness = `GET /healthz` and readiness = `GET /readyz` on port 9089. Timings come from `.Values.probes`, and each probe can still be turned off there. |
| `config.nwdaf.image` | The chart composes images as `images.repository` + tag, and `images.repository` applies to every NF. The NWDAF image is not published under `ghcr.io/omec-project/`, so this optional full reference lets one NF come from another registry. |
| `registerIPv4` and `metricsPort` injected | The other NFs register the bare Service name (for example `pcf`) and use fixed metrics ports. |

### Effect when `config.nwdaf.deploy` is false

The rendered objects are the same as upstream, with one exception: `logger.NWDAF:
{debugLevel: info}` appears in the configuration of every NF that receives `config.logger`
(AMF, AUSF, NRF, NSSF, PCF, SMF, UDM, UDR, webui). That is how the chart shares logger
settings. Each of these NFs decodes its configuration with `yaml.Unmarshal`, which is lenient,
into `util/logger.Logger` (util v1.9.1), and that type already has an `NWDAF` field, so the key
is harmless. Because no Deployment carries a ConfigMap checksum, an upgrade does not restart
those NFs; they read the new key at their next restart.

## Validation

```sh
scripts/install-tools.sh helm kubeconform   # Helm v3.20.0 (as OnRamp), kubeconform v0.8.0
source scripts/devenv.sh
make helm-check
```

`make helm-check` runs `deploy/helm/prepare-chart.sh`, which:
- fetches the pinned commits of `sdcore-helm-charts` and `aether-onramp` into `build/helm`;
- applies the patches;
- runs `helm dependency update` for the Bitnami subcharts and checks them against the SHA-256
  values in `upstream.env`.

It then runs `go test -tags helm ./test/helmchart/...`. It needs network access to GitHub and
registry-1.docker.io; downloads are cached under `build/helm`. `SDCORE_HELM_CHARTS_REPO` and
`AETHER_ONRAMP_REPO` can point at local clones. Nothing is installed in a cluster.

The main checks:

| Test | What it checks |
|---|---|
| `TestLint` | `helm lint --strict` on upstream and on the patched chart with the NWDAF off, on, and on with ServiceMonitors |
| `TestDeployFalseMatchesUpstream` | with the NWDAF off (with and without `servicemonitor.enabled`): the same objects as upstream, identical apart from the per-render certificates and checksums and the `logger.NWDAF` entry described above |
| `TestDeployTrueAddsOnlyNWDAF` | turning it on adds exactly ServiceAccount, Secret `nwdaf-certs`, ConfigMap, Service and Deployment `nwdaf` (plus the ServiceMonitor when enabled) and changes nothing else |
| `TestNWDAFDeployment` | for eight value sets (defaults; another namespace and cluster domain; empty cluster domain; ServiceMonitor; image override; `values-nwdaf-dev.yaml`; the OnRamp values; the OnRamp IMS values): Recreate strategy, one replica, labels and selector, non-root UID 1000, init containers, image, command, `SSL_CERT_FILE`, probes and their ports, Service ports, volume mounts (`/opt`, `/var/run/certs`, CA bundle), the run script (`exec`, `sh -n`), shutdown time versus the termination grace period, and the TLS material (below). It also loads the rendered `nwdafcfg.yaml` with the NWDAF's own loader (`factory.Parse`) and checks the advertised name, ports, scheme, binding address, MongoDB database and URL, NRF URI, readiness setting and log level |
| `TestRenderRejectsPortMismatch` | conflicting `sbi.port` or `metricsPort` fails the render; equal values pass |
| `TestLoaderRejectsBareServiceName` | the loader check is not vacuous: `registerIPv4: nwdaf` renders, and the NWDAF rejects it |
| `TestKubeconform` | `kubeconform -strict` against Kubernetes 1.36.4 (OnRamp's RKE2) and the ServiceMonitor CRD schema, for all objects of three renders and the OnRamp ServiceMonitor |
| `TestOnRampFiles` | `deploy/onramp/nwdaf-monitor.yaml` is the file the OnRamp patch adds, is listed in the kustomization, and selects the NWDAF Service and port; both OnRamp values templates carry the NWDAF block |

Further tests render the overlays in this directory and the dedicated MongoDB values of
`deploy/mongodb-nwdaf` (including that the embedded `self-init.sh` equals the script file).

The TLS checks run against the certificates in each render:
- the `nwdaf-certs` key pair matches;
- it verifies for server auth against the chart's shared CA as `registerIPv4`, `nwdaf` and
  `nwdaf.<ns>.svc`;
- when `nrfUri` is https, the NRF's certificate verifies for the `nrfUri` host (`nrf`) against
  the same CA.

The shutdown check works as follows. Deregistration (at most 5 s) and the SBI drain share
`shutdownGracePeriod` (10 s); the metrics server then gets up to 2 s. The total, 12 s, must stay
below `terminationGracePeriodSeconds`. That is not set, so the Kubernetes default of 30 s applies.

## Assumptions

- The image runs as UID/GID 1000 and has `/bin/sh` and a writable `/tmp` (see the
  `Dockerfile`).
- `/healthz` stays 200 while the process serves HTTP. `/readyz` is 200 only when the SBI
  listener is up and, unless `readiness.requireNrfRegistration` is false, the NRF registration
  holds; with a MongoDB store, the store must also be initialised and have completed a round
  trip within `readiness.mongoLossTolerance`. It answers 503 from the moment SIGTERM arrives.
- The release namespace equals the namespace the pod runs in. Every name derived from it
  (certificate, `registerIPv4`) uses `.Release.Namespace`, as the chart already does.
- Nothing waits for the NRF or MongoDB before the NWDAF starts: the NWDAF retries registration
  every `registrationRetry` (10 s) and is not Ready until registered.
- `plmnList` defaults to 001/01, OnRamp's default PLMN. The NWDAF does not read the PLMN from
  the webconsole the way AMF and SMF do through `managedByConfigPod`.
- `resources.nwdaf` (1 CPU, 1 Gi) is an estimate, not a measured requirement.

## Regenerating the patches

Work in a clone of the base commit, then write each patch with its header (the header lines
before the first `diff --git` are ignored by `git apply`):

```sh
git add -N 5g-control-plane/templates/*nwdaf* 5g-control-plane/templates/bin/_nwdaf-run.sh.tpl
git diff -- 5g-control-plane   # body of patches/0001-…
git diff -- .github            # body of patches/0002-…
```

Then run `make helm-check`.
