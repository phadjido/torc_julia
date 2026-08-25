module torcjulia

include("runtime.jl")
import .runtime: submit, result, input, kw_input, wait, finalize, init,
                 launch, spmd, map, starmap, reduce, map_async,
                 mapReduce, ready, get, filter, starmap_async, scan, shm_alloc,
                 mapPairs, mapPairsReduce, ctx, _torc_tls_get_id, gettime, launch_mpi_workers, remove_mpi_worker, submit_wait,
                 set_logger_level, _enable_stealing, TaskPriority, TorcTask, TORC_NUM_WORKERS
export submit, result, input, kw_input, wait, start, set_logger_level, spmd, map, starmap, scan, shm_alloc, launch_mpi_workers, remove_mpi_worker,
       reduce, ready, get, map_async, starmap_async, mapReduce, filter, mapPairs, mapPairsReduce, TaskPriority, TorcTask, gettime, submit_wait

const node_id = () -> Int(runtime.ctx[].rank)
const num_nodes = () -> Int(runtime.ctx[].num_procs)
const num_local_workers = () -> Int(runtime.TORC_NUM_WORKERS)
const num_workers = () -> Int(runtime.ctx[].num_procs) * Int(runtime.TORC_NUM_WORKERS)
const worker_local_id = () -> Int(runtime._torc_tls_get_id())
const worker_id = () -> Int(runtime.ctx[].rank) * Int(runtime.TORC_NUM_WORKERS) + Int(runtime._torc_tls_get_id())

enable_stealing() = (runtime._enable_stealing())
disable_stealing() = (runtime._disable_stealing())
set_scheduling_policy(policy::Symbol, weights::Union{Vector{Int}, Nothing} = nothing) = (runtime._set_scheduling_policy(policy, weights))

"""
    start(func::Function; MPI_finalize::Bool = true)

Initialize and launch the torcjulia runtime

1. init(): Sets up runtime infrastructure and spawns a dedicated server thread for inter-process communication (if running with multiple MPI processes)
2. launch(func):  Executes the user function on rank 0's main thread while worker threads across all MPI processes handle submitted tasks
3. torc_finalize(MPI_finalize): Terminates server threads, gathers execution statistics and optionally finalizes MPI
"""
function start(func::Function; MPI_finalize::Bool = true)
    init()  
    launch(func) 
    finalize(MPI_finalize) 
end

end