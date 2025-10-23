module torcjl

include("runtime.jl")
using .runtime

using MPI

const node_id = () -> RANK
const num_nodes = () -> NUM_PROCS
const num_local_workers = () -> TORC_NUM_WORKERS
const num_workers = () -> NUM_PROCS * TORC_NUM_WORKERS
const worker_local_id = () -> _torc_tls_get_id()
const worker_id = () -> RANK * TORC_NUM_WORKERS + _torc_tls_get_id()

function start(func)
    init(); 
    launch(func)                
    
    nothing

end


end