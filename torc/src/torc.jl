module torcjl

include("runtime.jl")
using .runtime

const node_id = () -> ctx.rank
const num_nodes = () -> ctx.num_procs
const num_local_workers = () -> TORC_NUM_WORKERS
const num_workers = () -> ctx.num_procs * TORC_NUM_WORKERS
const worker_local_id = () -> _torc_tls_get_id()
const worker_id = () -> ctx.rank * TORC_NUM_WORKERS + _torc_tls_get_id()

enable_stealing() = (runtime.TORC_STEALING_ENABLED = true)
disable_stealing() = (runtime.TORC_STEALING_ENABLED = false)

function start(func)
    init(); 
    launch(func)                
    
    nothing

end


end