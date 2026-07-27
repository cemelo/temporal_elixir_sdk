#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Integration tests run by default now; --only narrows this to just them, and
# TEMPORAL_REQUIRE_INTEGRATION makes an unavailable server an error rather than a skip.
TEMPORAL_REQUIRE_INTEGRATION=1 mix test --only integration --trace
