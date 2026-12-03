<!--
SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
SPDX-FileCopyrightText: 2026 TOSSI Foundation
SPDX-License-Identifier: Apache-2.0
-->

# Provenance of the 3GPP Rel-18 OpenAPI files

The NWDAF's wire formats come from the 3GPP Release 18 OpenAPI files. This
repository **does not contain those files**. `scripts/fetch-3gpp-apis.sh` (run by
`make fetch-apis`) downloads them into `api/3gpp/rel-18/yaml/`, which git ignores, and
verifies each one against `manifest.sha256`.

## Source

| Item | Value |
|---|---|
| Repository | 3GPP Forge `5G_APIs`, https://forge.3gpp.org/rep/all/5G_APIs |
| Branch | `REL-18` (README: "Release status: Frozen", "API version: September 2026") |
| Pinned commit | `23e067d6e0ca5cade08e94cd000a6cb721fba037` (committed 2026-10-03, branch head on 2026-10-10) |
| Why a commit | The repository publishes no release tags; a commit hash is the only immutable reference |
| Download URL form | `https://forge.3gpp.org/rep/all/5G_APIs/-/raw/<commit>/<file>` |
| File list and SHA-256 | `manifest.sha256` (this directory) |
| Configuration | `source.env` (this directory) |

## Root APIs and their versions at the pinned commit

| File | API | `info.version` |
|---|---|---|
| TS29520_Nnwdaf_EventsSubscription.yaml | Nnwdaf_EventsSubscription | 1.3.3 |
| TS29520_Nnwdaf_AnalyticsInfo.yaml | Nnwdaf_AnalyticsInfo | 1.3.5 |
| TS29518_Namf_EventExposure.yaml | Namf_EventExposure | 1.3.1 |
| TS29508_Nsmf_EventExposure.yaml | Nsmf_EventExposure | 1.3.2 |
| TS29510_Nnrf_NFManagement.yaml | Nnrf_NFManagement | 1.3.4 |
| TS29510_Nnrf_NFDiscovery.yaml | Nnrf_NFDiscovery | 1.3.4 |
| TS29571_CommonData.yaml | Common Data Types | 1.5.6 (TS 29.571 V18.13.0) |

Every other file in the manifest is there only because a root file refers to it
through `$ref`, directly or indirectly.

The Nnwdaf YAMLs at this commit are byte-identical to those bundled with
TS 29.520 V18.15.0 (archive `29520-if0.zip`). `TS29571_CommonData.yaml` is newer than the
copy bundled with TS 29.571 V18.12.0 (1.5.5); the pinned version is the one that counts.

## Terms of use

The files carry "(c) 3GPP Organizational Partners (ARIB, ATIS, CCSA, ETSI, TSDSI, TTA,
TTC). All rights reserved." The Forge repository states no open licence. Therefore:

- the files are fetched as a local build input and are never committed or redistributed
  by this repository;
- code generated from them (`internal/models/gen/*.gen.go`) and the intermediate bundle
  (`build/apibundle/`) are build artifacts, also git-ignored;
- hand-written code uses the attribute names defined by the APIs, which are interface
  facts needed for interoperability, and no 3GPP prose.

Whether compiled binaries or container images that contain code generated from these
files raise any redistribution question is a legal judgement this repository does not
make. **Needs review** before the first public release.

## Changing the pin

1. Set `FORGE_COMMIT` in `source.env`.
2. Run `scripts/fetch-3gpp-apis.sh --update`. It recomputes the file set by following
   `$ref` from `ROOT_FILES` and rewrites `manifest.sha256`.
3. Review the manifest diff, re-run `make generate test`, and update the version table
   above.
