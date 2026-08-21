#!/bin/bash

PROCS=${1:-4}
THREADS=${2:-4}
JULIA=${3:-/opt/julia-1.11.1/bin/julia}
PROJECT=${4:-/home/hpclab01/torc_julia}
DIR="$(dirname "$0")/examples/julia"

total=0
success=0
failed=0

for file in "$DIR"/*.jl; do
    [ -f "$file" ] || continue

    total=$((total + 1))
    echo "running: $file"

    if mpiexecjl -n "$PROCS" "$JULIA" --project="$PROJECT" -t "$THREADS" "$file"; then
        success=$((success + 1))
        echo "✓ -> $file"
    else
        failed=$((failed + 1))
        echo "✗ -> $file"
    fi

    echo
done

echo "----------------------------"
echo "total:   $total"
echo "success: $success"
echo "failed:  $failed"
echo "----------------------------"

exit "$failed"