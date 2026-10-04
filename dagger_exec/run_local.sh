#!/bin/bash

NUM_WORKERS=2
JNT=2


# One-time precompilation setup
if [ ! -f "Project.toml" ]; then
    julia -e 'using Pkg; Pkg.activate("."); Pkg.add("Dagger"); Pkg.precompile()'
else
    # Precompile again if dependencies change
    julia -e 'using Pkg; Pkg.activate("."); Pkg.precompile()'
fi


echo "Running with $NUM_WORKERS workers... and $JNT threads"

NUM_WORKERS=$NUM_WORKERS JULIA_NUM_THREADS=$JNT julia --project=. main_dagger_local.jl
