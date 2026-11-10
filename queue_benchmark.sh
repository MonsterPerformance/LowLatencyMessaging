#!/usr/bin/env bash
# Queues without Aeron: mutex (pop, drain), then lock-free (pop, drain).
# Extra options are passed on, for example: ./queue_benchmark.sh --seconds 10
set -euo pipefail

benchmark="$(dirname "$(readlink -f "$0")")/build/queue_benchmark"

for queue in mutex lockfree
do
    echo "=== $queue ==="
    "$benchmark" --queue "$queue" --rate 1000000 "$@"
    echo
done
