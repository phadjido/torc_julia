#!/bin/bash
set -e

# ---- Configuration ----
REMOTE_HOST="phadjido@150.140.143.251"                 # [user@]host for the second machine
REMOTE_JULIA="julia"                     # julia path on host2 (e.g. /opt/julia/bin/julia)
REMOTE_PROJECT="/home/phadjido/julia_tests"  # ABSOLUTE path on host2 (do not use $HOME: it expands locally)

NUM_LOCAL_WORKERS=0                      # extra workers on this machine (besides the master)
NUM_REMOTE_WORKERS=1                     # workers on host2
JNT=2                                    # threads per process (master included)

# ---- Local project setup (first time only) ----
if [ ! -f "Project.toml" ]; then
    julia --project=. -e 'using Pkg; Pkg.add("Dagger")'
fi

# ---- Checks ----
echo "Checking SSH to $REMOTE_HOST ..."
ssh -o BatchMode=yes "$REMOTE_HOST" true \
    || { echo "Passwordless SSH to $REMOTE_HOST failed"; exit 1; }

echo "Checking Julia versions ..."
LOCAL_VER=$(julia --version)
REMOTE_VER=$(ssh "$REMOTE_HOST" "$REMOTE_JULIA --version")
echo "  local:  $LOCAL_VER"
echo "  remote: $REMOTE_VER"
if [ "$LOCAL_VER" != "$REMOTE_VER" ]; then
    echo "Julia versions differ; install the same version on both machines"; exit 1
fi

# ---- Sync project to host2 so both use identical package versions ----
echo "Syncing project to $REMOTE_HOST:$REMOTE_PROJECT ..."
ssh "$REMOTE_HOST" "mkdir -p $REMOTE_PROJECT"
scp -q Project.toml Manifest.toml main_dagger_remote.jl "$REMOTE_HOST:$REMOTE_PROJECT/"
ssh "$REMOTE_HOST" "cd $REMOTE_PROJECT && $REMOTE_JULIA --project=. -e 'using Pkg; Pkg.instantiate(); Pkg.precompile()'"

# Verify with exactly the command line the worker will use
echo "Verifying Dagger loads on $REMOTE_HOST ..."
ssh "$REMOTE_HOST" "cd $REMOTE_PROJECT && $REMOTE_JULIA --project=$REMOTE_PROJECT -e 'using Dagger; println(\"Dagger at \", pathof(Dagger)); println(\"depot: \", first(DEPOT_PATH))'" \
    || { echo "Dagger does not load on $REMOTE_HOST with --project=$REMOTE_PROJECT"; exit 1; }

# ---- Run ----
echo "Running: master + $NUM_LOCAL_WORKERS local worker(s) here, $NUM_REMOTE_WORKERS on $REMOTE_HOST, $JNT threads each"

REMOTE_HOST=$REMOTE_HOST \
REMOTE_JULIA=$REMOTE_JULIA \
REMOTE_PROJECT=$REMOTE_PROJECT \
NUM_LOCAL_WORKERS=$NUM_LOCAL_WORKERS \
NUM_REMOTE_WORKERS=$NUM_REMOTE_WORKERS \
WORKER_THREADS=$JNT \
    julia --threads=$JNT --project=. main_dagger_remote.jl
