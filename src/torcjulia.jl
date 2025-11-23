module torcjulia

include("runtime.jl")
import .runtime: submit, result, input, torc_wait, torc_finalize, init,
                 launch, spmd, torc_map, torc_starmap, torc_reduce, torc_map_async,
                 torc_mapReduce, ready, get, torc_filter, torc_starmap_async, torc_scan, shm_alloc, torc_argo_barrier,
                 torc_argo_node_id, torc_argo_number_of_nodes, argo_dsm_alloc, argo_init, argo_finalize,
                 torc_mapPairs, torc_mapPairsReduce, ctx, _torc_tls_get_id,
                 set_logger_level, _enable_stealing, TaskPriority, TORC_NUM_WORKERS
export submit, result, input, torc_wait, start, set_logger_level, spmd, torc_map, torc_starmap, torc_scan, shm_alloc, argo_init, argo_finalize,
       torc_reduce, ready, get, torc_map_async, torc_starmap_async, torc_mapReduce, torc_filter, torc_mapPairs, torc_mapPairsReduce, TaskPriority,
       torc_argo_barrier, torc_argo_node_id, torc_argo_number_of_nodes, argo_dsm_alloc

const node_id = () -> runtime.ctx.rank
const num_nodes = () -> runtime.ctx.num_procs
const num_local_workers = () -> runtime.TORC_NUM_WORKERS[]
const num_workers = () -> runtime.ctx.num_procs * runtime.TORC_NUM_WORKERS[]
const worker_local_id = () -> runtime._torc_tls_get_id()
const worker_id = () -> runtime.ctx.rank * runtime.TORC_NUM_WORKERS[] + runtime._torc_tls_get_id()

enable_stealing() = (runtime._enable_stealing())
disable_stealing() = (runtime._disable_stealing())

function start(func; MPI_finalize = true)
    init()  
    launch(func) 
    torc_finalize(MPI_finalize)        
end

end