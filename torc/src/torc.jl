module torcjulia

include("runtime.jl")
import .runtime: submit, result, input, torc_wait, torc_finalize, init, launch, spmd, map, starmap, reduce, map_async, mapReduce, ready, get,
                 ctx, _torc_tls_get_id, set_logger_level, _enable_stealing, TORC_NUM_WORKERS
export submit, result, input, torc_wait, start, set_logger_level, spmd, map, starmap, reduce, ready, get, map_async, mapReduce

const node_id = () -> runtime.ctx.rank
const num_nodes = () -> runtime.ctx.num_procs
const num_local_workers = () -> runtime.TORC_NUM_WORKERS
const num_workers = () -> runtime.ctx.num_procs * runtime.TORC_NUM_WORKERS
const worker_local_id = () -> runtime._torc_tls_get_id()
const worker_id = () -> runtime.ctx.rank * runtime.TORC_NUM_WORKERS + runtime._torc_tls_get_id()

enable_stealing() = (runtime._enable_stealing())
disable_stealing() = (runtime._disable_stealing())

function start(func)
    init()
    launch(func) 
    torc_finalize()        
end

end