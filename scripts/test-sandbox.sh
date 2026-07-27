#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Sandbox tests need Docker, so they stay opt-in.
TEMPORAL_SANDBOX=1 mix test --only sandbox --trace
