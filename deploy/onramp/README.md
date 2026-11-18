<!--
SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
SPDX-License-Identifier: Apache-2.0
-->

# NWDAF in Aether OnRamp

The OnRamp side of the NWDAF: a patch for Aether OnRamp, kept here instead of in a fork, and
checked offline by `make helm-check`. The OnRamp playbooks themselves have not been run with
these changes.

## Files

| Path | Content |
|---|---|
| `patches/0001-onramp-add-nwdaf.patch` | the OnRamp change: NWDAF block in both 5GC values templates, `nwdaf-monitor.yaml`, kustomization entry |
| `sdcore-5g-values-nwdaf.snippet.yaml` | the NWDAF values with the NWDAF switched on, as plain YAML (no Ansible variables) |
| `nwdaf-monitor.yaml` | the ServiceMonitor the patch adds (identical; checked by `make helm-check`) |

Base: `opennetworkinglab/aether-onramp` **`c01b508b`** (`main`). Apply in a
checkout of that commit with `git apply /path/to/sdcore-nwdaf/deploy/onramp/patches/*.patch`.

## What the patch changes

| File | Change |
|---|---|
| `deps/5gc/roles/core/templates/sdcore-5g-values.yaml` | under `5g-control-plane: config:`, `nwdaf.deploy` and `nwdaf.image` taken from `core.nwdaf.deploy` (default `false`) and `core.nwdaf.image` (default empty) |
| `deps/5gc/roles/core/templates/sdcore-5g-values-ims.yaml` | the same, plus `nrfUri: http://nrf:29510`, because the NRF serves plain http in this variant |
| `deps/amp/roles/monitor-load/templates/5g-monitoring/nwdaf-monitor.yaml` (new) | ServiceMonitor `nwdaf` in `aether-5gc`, selecting `app: nwdaf` on port `prometheus-exporter`, the same as `amf-monitor.yaml` |
| `deps/amp/roles/monitor-load/templates/5g-monitoring/kustomization.yaml` | lists `nwdaf-monitor.yaml` |

The variables are read with `core.get('nwdaf', {})`, the pattern the template already uses
for `core.mongodb`. None of the 14 `vars/main*.yml` blueprints has to change, and the
NWDAF stays off unless a blueprint sets it.

## Enabling the NWDAF

1. Build the chart tree: a checkout of `sdcore-helm-charts` at the base commit in
   `../upstream.env` with `../helm/patches` applied, then `helm dep up` of its
   `5g-control-plane` (OnRamp refuses to deploy local charts without the subcharts; see
   `deps/5gc/roles/core/tasks/install.yml:272-284`).
2. In `vars/main.yml`:

   ```yaml
   core:
     helm:
       local_charts: true
       chart_ref: /path/to/sdcore-helm-charts/sdcore-helm-charts   # the umbrella chart
     nwdaf:
       deploy: true
       image: <registry>/5gc-nwdaf:<tag>                           # an image the cluster can pull
   ```
3. `make aether-5gc-install` (or `make 5gc-core-install` for the core alone), then `make aether-amp-install` for
   the ServiceMonitor.

## `local_charts` versus `chart_version`

Read in `deps/5gc/roles/core/tasks/install.yml` at the base commit:

- **`local_charts: false`** (the default): OnRamp installs `chart_ref`
  `oci://ghcr.io/omec-project/sd-core` at `chart_version` 5.0.0 (`vars/main.yml:29-31`). That
  chart has no NWDAF templates. `config.nwdaf.*` is then an unused value: **no NWDAF is
  deployed and no error is reported.** This was checked by rendering the OnRamp values with
  the unpatched chart (`main`, not the 5.0.0 package itself).
- **`local_charts: true`**:
  - `chart_ref` must be the path of the umbrella chart directory on the Ansible controller.
    Its parent directory, the whole chart tree, is archived without `.git` and unpacked to
    `/tmp/sdcore-helm-charts` on the master node (`:156-231`).
  - OnRamp checks that `5g-control-plane/charts` holds the subcharts (`:237-284`), runs
    `helm dep up` on the umbrella chart (`:286-292`), and installs it with `chart_version`
    omitted (`:303-304`). The chart versions in the tree are `0.0.0`, which is how the
    repository keeps them.
- **The patches apply to chart `main` (5.1.0-dev), not to the `v5.0.0` tag.** A
  `local_charts` deployment therefore also moves every other NF from chart 5.0.0 to
  `main`: newer templates, and for example `5gc-webui:rel-3.1.4` instead of `rel-3.1.3`.
  The alternative is to rework the patches for `v5.0.0`.
- **A published chart that contains the NWDAF**: once one exists, set `chart_ref` and
  `chart_version` to it and leave `local_charts: false`. That needs either upstream
  acceptance or a chart registry of one's own; neither exists yet.

## Monitoring

`deps/amp/roles/monitor-load/tasks/install.yml:35-48` copies the `5g-monitoring` directory
to the master node unchanged and runs `kubectl apply -k`. The NWDAF ServiceMonitor is
therefore created even when the NWDAF is off. It then selects nothing, the same as
`metricfunc-monitor.yaml` when metricfunc is off. The Grafana dashboard
(`5g-dashboard.json`) has no NWDAF panels; none were added.

## Checked offline

| Check | How | Result |
|---|---|---|
| The patch applies to the base commit | `deploy/helm/prepare-chart.sh` (`git apply --check`) | applies |
| The Jinja templates render | A one-off render with Jinja2 3.0.3 of `sdcore-5g-values.yaml` with `vars/main.yml` and of `-ims` with `vars/main-ims.yml`, with Ansible's `bool`, `ternary` and `to_json` filters reimplemented and a stand-in `ansible_default_ipv4` fact. **Ansible itself was not run.** | default: `deploy: false, image: ""`; with `core.nwdaf`: `deploy: true` and the image; IMS adds `nrfUri: http://nrf:29510` |
| The chart renders with those values | `helm template` of the patched `5g-control-plane` with the rendered `5g-control-plane:` section | off: no NWDAF objects; on: the five NWDAF objects with the configured image, and the http NRF URI in the IMS variant |
| The same values with the unpatched chart | as above, upstream chart | no NWDAF objects, no error |
| The umbrella chart OnRamp installs | One-off: `helm dependency update` and `helm template sd-core` of the patched `sdcore-helm-charts/sdcore-helm-charts` with the full rendered values files, then `kubeconform -strict` (Kubernetes 1.36.4) | off: 81 objects, no NWDAF; on: 86 objects including the five NWDAF objects; all valid |
| Snippet and IMS values give a working NWDAF configuration | `make helm-check` (`TestNWDAFDeployment`, cases "OnRamp values" and "OnRamp IMS values") | pass; the rendered configuration loads with the NWDAF's own loader |
| The ServiceMonitor is valid and selects the NWDAF Service | `make helm-check` (`TestKubeconform`, `TestOnRampFiles`) | pass |

Not checked: Ansible runs, `kubectl apply -k` / `kustomize build` of the monitoring
directory, Prometheus scraping, and an OnRamp-driven installation in a cluster.
