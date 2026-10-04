#!/bin/bash
#SBATCH --job-name=dagger
#SBATCH --nodes=2
#SBATCH --ntasks-per-node=2          # processes per node (master is one of them)
#SBATCH --cpus-per-task=4            # cores per process = Julia threads per process
#SBATCH --time=00:10:00
#SBATCH --output=dagger_%j.out
##SBATCH --exclusive                 # recommended for benchmarks: no other jobs on the nodes
##SBATCH --hint=nomultithread        # use physical cores only

set -e
cd "$SLURM_SUBMIT_DIR"               # must be on a filesystem shared by all nodes

# module load julia                  # if your cluster provides Julia as a module
JULIA=${JULIA:-julia}

# Make sure packages are installed and precompiled before the timed run
$JULIA --project=. -e 'using Pkg; Pkg.instantiate(); Pkg.precompile()'

# Shared secret for master/worker authentication (16 hex chars = Distributed's limit)
export DAGGER_COOKIE=$(head -c 8 /dev/urandom | od -An -tx1 | tr -d ' \n')

echo "Job $SLURM_JOB_ID: $SLURM_NTASKS processes on $SLURM_JOB_NUM_NODES nodes," \
     "$SLURM_CPUS_PER_TASK threads each"

# One srun for ALL processes, same binding for every rank (as with MPI).
# Rank 0 becomes the Dagger master, the others connect to it as workers.
srun --cpus-per-task=$SLURM_CPUS_PER_TASK --cpu-bind=cores --distribution=block:block \
     $JULIA --project=. --threads=$SLURM_CPUS_PER_TASK main_dagger_slurm.jl
