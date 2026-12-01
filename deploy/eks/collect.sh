#!/usr/bin/env bash
# Copies /data/results out of the loadgen pod into ./results (for upload as an artifact).
set -uo pipefail
mkdir -p results
kubectl -n exsim-tools exec loadgen-0 -- tar czf - -C /data results 2>/dev/null | tar xzf - -C . \
  || echo "could not copy the results out of the loadgen pod"
du -sh results 2>/dev/null
