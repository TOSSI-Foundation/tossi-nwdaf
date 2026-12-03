# SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
#
# Source this file to put the user-local toolchain (scripts/install-tools.sh) on PATH:
#   source scripts/devenv.sh

TOOLS_PREFIX="${TOOLS_PREFIX:-$HOME/.local}"
export PATH="$TOOLS_PREFIX/sdk/go/bin:$HOME/go/bin:$TOOLS_PREFIX/bin:$PATH"
