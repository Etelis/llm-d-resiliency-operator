#!/usr/bin/env bash
set -Eeuo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=test/scripts/e2e-common.sh
source "$here/e2e-common.sh"
run_e2e
