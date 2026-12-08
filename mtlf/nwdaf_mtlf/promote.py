# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""The operator's promotion of a staged candidate (automatic promotion stays off):

    python -m nwdaf_mtlf.promote --registry /data/registry --key NF_LOAD/AMF/load_mean --sha <sha256> --by <name>

Before promoting, the operator checks the candidate's shadow evaluation at the AnLF
(nwdaf model-state shadow, then nwdaf model-state assess): a promotion here makes the AnLF offer it
at its next subscription (within 30 min), and the AnLF activates it unless it holds it suspended
or revoked. The promotion is recorded in the registry (promotedBy)."""

import argparse
import json
import sys

from .registry import Registry


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--registry", required=True)
    p.add_argument("--key", required=True)
    p.add_argument("--sha", required=True)
    p.add_argument("--by", required=True, help="the operator's name (recorded)")
    a = p.parse_args(argv)
    try:
        e = Registry(a.registry).promote_staged(a.key, a.sha, a.by)
    except ValueError as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({"key": a.key, "modelId": e.get("modelId"), "modelUniqueId": e["modelUniqueId"], "sha256": e["sha256"],
                      "promotedBy": a.by}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
