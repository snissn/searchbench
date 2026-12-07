#!/usr/bin/env bash
# TreeDB SearchBench entrypoint
set -e
cd "$(dirname "$0")"
export ENGINE_NAME="TreeDB"
export ENGINE_TAGS='["Go","TreeDB","text-v3","Object-Storage"]'
export SEARCHBENCH_QUERIES="${SEARCHBENCH_QUERIES:-queries.json}"
exec ../lib/benchmark.sh "$@"
