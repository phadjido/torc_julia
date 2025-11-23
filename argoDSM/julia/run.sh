#!/bin/bash

set -e

SCRIPT="$( cd "$( dirname "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"

export ARGO_PRINT_STATISTICS=0 # disable argo stats log
export LD_LIBRARY_PATH=/usr/local/lib:$LD_LIBRARY_PATH 

NPROCS=2  
EXE="${1:-ex1}"

mpirun -np $NPROCS julia "$SCRIPT/"examples"/$EXE.jl"