module runtime

include("config.jl")
using .config

using MPI
using ThreadPinning

const torc_tls_id = fill(Int(-1), Threads.nthreads()) # maps the  os-level thread IDs to the torc-assigned IDs
const torc_tls_curr_task = [Ref{Dict{String, Any}}() for _ in 1:Threads.nthreads()]

const torc_executed = Atomic{Int}(0)
const server_thread_init = Threads.Condition()

@inline function _torc_tls_get_id()
    torc_tls_id[Threads.threadid()]
end

@inline function _torc_tls_set_id(id)
    torc_tls_id[Threads.threadid()] = id
end

@inline function _torc_tls_get_curr_task()
    torc_tls_curr_task[Threads.threadid()][]
end

@inline function _torc_tls_set_curr_task(task::Dict)
    torc_tls_curr_task[Threads.threadid()][] = task
end


mutable struct TaskT
    desc::Dict{Symbol,Any}   
end

TaskT(desc::Dict{Symbol,Any}) = new(desc)   

input(task::TaskT) = task.desc[:args]
kw_input(task::TaskT) = task.desc[:kwargs]
result(task::TaskT) = task.desc[:out]

function Base.finalize(task::TaskT)
    if haskey(task.desc, :parent)
        delete!(task.desc, :parent)
    end
    if haskey(task.desc, :args)
        delete!(task.desc, :args)
    end
    if haskey(task.desc, :kwargs)
        delete!(task.desc, :kwargs)
    end
    empty!(task.desc) 
end

function server_thread()
    _torc_tls_set_id(Threads.nthreads())
    lock(server_thread_init) do
        notify(server_thread_init)
    end
end



function init()
    MPI.Init_thread(MPI.THREAD_MULTIPLE); global TORC_COMM = MPI.COMM_WORLD
    global RANK = MPI.Comm_rank(TORC_COMM); global NUM_PROCS = MPI.Comm_size(TORC_COMM) 

    global TORC_STEALING_ENABLED = get(ENV, "TORCJL_STEALING", "False") == "True"
    global TORC_SERVER_YIELDTIME = (arg = tryparse(Float64, get(ENV, "TORCJL_SERVER_YIELDTIME", "0.01"))) === nothing ? 0.01 : arg
    global TORC_WORKER_YIELDTIME = (arg = tryparse(Float64, get(ENV, "TORCJL_WORKER_YIELDTIME", "0.01"))) === nothing ? 0.01 : arg
    global TORC_NUM_WORKERS, TORC_USE_SERVER
    TORC_NUM_WORKERS, TORC_USE_SERVER = NUM_PROCS == 1 ? (Threads.nthreads(), false) : (Threads.nthreads() - 1, true)

    if RANK == 0

        main_task = Dict{String, Any}(
            "deps"     => UInt64(0),
            "parent"   => UInt64(0),
            "level"    => UInt64(0),
        )

        main_task["mytask"] = pointer_from_objref(main_task)
        _torc_tls_set_id(RANK); _torc_tls_set_curr_task(main_task)

    end

    if TORC_USE_SERVER
        ThreadPinning.@spawnat Threads.nthreads() server_thread()

        lock(server_thread_init) do
            wait(server_thread_init)
        end
    end
    
    global torc_last_qid = RANK * TORC_NUM_WORKERS + 1 
    MPI.Barrier(comm)

end

function worker(torc_id)
    _torc_tls_set_id(torc_id)
    
    while true 
        task = dequeue()
        
        if task === nothing
            sleep(TORC_WORKER_YIELDTIME)
            # TODO: task stealing
            continue
        end

        if task["mytask"] == "none"
            break
        end

        work(task)
    
    end
end

function work(task)
    _torc_tls_get_curr_task(task)

    func = task["f"]; args = task["args"]; kwargs = tasks["kwargs"] 
    y = func(args...;  kwargs...) # unpacking of args into individual args

    if RANK == task["homenode"]
    
    end



end

function launch(func::Function)
    num_workers = TORC_USE_SERVER ? Threads.nthreads() - 1 : Threads.nthreads()
    roles = Vector{Function}(undef, num_workers)
    roles[1] = () -> (node_id() == 0 ? (func(); finalize()) : worker(0))
    for i in 2:num_workers
        roles[i] = () -> (worker(i))
    end

    MPI.Barrier(comm)
    @threads :static for i in 1:(num_workers)
        roles[i]()
    end
end


export init, launch, RANK, NUM_PROCS, TORC_NUM_WORKERS, TORC_COMM, _torc_tls_get_id

end