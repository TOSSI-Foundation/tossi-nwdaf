<!--
SPDX-FileCopyrightText: 2026 TOSSI Foundation
SPDX-License-Identifier: Apache-2.0
-->

# TossiCore-shaped bodies

These JSON files are what the TossiCore NRF, AMF and SMF put on the wire for the
operations the NWDAF uses. They are not hand-written. `generator/` builds the objects the
way the TossiCore code does and serialises them with omec-project/openapi **v2.2.5** (the
version the TossiCore NFs pin) and the same encoder the NFs use
(`json.NewEncoder(...).Encode`, as in `openapi.SetBody`).

| File | TossiCore source of the behaviour |
|---|---|
| `nrf_register_response.json` | NRF NFRegister response body; `nwdafInfo` not stored (`nrf/context/management_data.go:377-396`) |
| `nrf_patch_response.json` | NRF NFUpdate / heartbeat response, 200 with full profile (`nrf/producer/nf_management.go:147`) |
| `nrf_status_notify_registered.json`, `nrf_status_notify_deregistered.json` | NRF NFStatusNotify body (`nrf/producer/nf_management.go:860-863`) |
| `nrf_subscription_created.json` | NRF NFStatusSubscribe response, UUID subscription ID (`nrf/context/management_data.go:332-340`) |
| `amf_ee_created.json` | AMF Namf_EventExposure create response, bare ID (`amf/producer/event_exposure.go:61`, `:156`) |
| `smf_ee_not_implemented.json` | SMF Nsmf_EventExposure 501 body (`smf/eventexposure/routers.go:94-96`) |

Regenerate with `make sdcore-fixtures`. Re-check after bumping the TossiCore versions.
