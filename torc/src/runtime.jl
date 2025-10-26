module runtime

include("config.jl")
using .config

using MPI
using ThreadPinning
using ConcurrentCollections

using Match

struct MPIContext
    comm::MPI.Comm
    rank::UInt64
    num_procs::UInt64
end

function MPIContext()
    MPI.Init_thread(MPI.THREAD_MULTIPLE)
    comm = MPI.COMM_WORLD
    rank = MPI.Comm_rank(comm)
    num_procs = MPI.Comm_size(comm)
    return MPIContext(comm, rank, num_procs)
end

const ctx = MPIContext()

TORC_STEALING_ENABLED = get(ENV, "TORC_STEALING", "False") == "True"
const TORC_SERVER_YIELDTIME = (arg = tryparse(Float64, get(ENV, "TORC_SERVER_YIELDTIME", "0.01"))) === nothing ? 0.01 : arg
const TORC_WORKER_YIELDTIME = (arg = tryparse(Float64, get(ENV, "TORC_WORKER_YIELDTIME", "0.01"))) === nothing ? 0.01 : arg
const TORC_NUM_WORKERS, const TORC_USE_SERVER = ctx.num_procs == 1 ? (Threads.nthreads(), false) : (Threads.nthreads() - 1, true)

const torc_tls_id = fill(Int(-1), Threads.nthreads()) # maps the os-level thread IDs to the torc-assigned IDs
const torc_tls_curr_task = [Ref{Dict{String, Any}}() for _ in 1:Threads.nthreads()]

torc_queue = [ConcurrentQueue{Dict{Symbol, Any}}() for _ in 1:(TORC_QUEUE_LEVELS + 1)]

const torc_executed = Atomic{UInt64}(0)
const torc_created = Atomic{UInt64}(0)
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

mutable struct Task
    desc::Dict{Symbol,Any}   
end

@inline input(task::Task) = task.desc[:args]

@inline kw_input(task::Task) = task.desc[:kwargs]

@inline result(task::Task) = task.desc[:out]

function Base.finalize(task::Task)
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

function init()
    if ctx.rank == 0

        main_task = Dict{Symbol, Any}(
            :deps   => Atomic{UInt64}(0),
            :parent => UInt64(0),
            :level  => UInt64(0),
            :completed => ConcurrentVector{Dict{Symbol, Any}}()
        )   

        main_task[:mytask] = pointer_from_objref(main_task)
        _torc_tls_set_id(ctx.rank); _torc_tls_set_curr_task(main_task)

    end

    if TORC_USE_SERVER
        ThreadPinning.@spawnat Threads.nthreads() server_thread()

        lock(server_thread_init) do
            wait(server_thread_init)
        end
    end
    
    global torc_last_qid = Atomic{UInt64}(ctx.rank * TORC_NUM_WORKERS)
    MPI.Barrier(comm)

end

function launch(func::Function)
    num_workers = TORC_USE_SERVER ? Threads.nthreads() - 1 : Threads.nthreads()
    roles = Vector{Function}(undef, num_workers)
    roles[1] = () -> (ctx.rank == 0 ? (func(); finalize()) : worker(0))
    for i in 2:num_workers
        roles[i] = () -> (worker(i))
    end

    MPI.Barrier(comm)
    @threads :static for i in 1:num_workers
        roles[i]()
    end
end

function submit(func, args...; qid = -1, callback = nothing, async_callback = true, counted = true, kwargs...)
    # qid (when given by the user) corresponds to the ID of the MPI process that holds the desired queue
    if qid >= ctx.num_procs
        throw(DomainError(qid, "qid must be less than $(ctx.num_procs) (the total number of MPI processes)"))
    end

    if isnothing(qid)
        return
    end

    # rr if the user didn't provide a specific node id
    if qid == -1
        qid = torc_last_qid[] == ctx.num_procs * TORC_NUM_WORKERS ?
            atomic_xchg!(torc_last_qid, Int64(0)) :
            atomic_add!(torc_last_qid, Int64(1))
        qid = trunc(UInt64, qid / TORC_NUM_WORKERS)
    end

    task = create_task(func, callback, async_callback, counted, args...; kwargs...)
    task[:mytask] = pointer_from_objref(task)

    counted ? atomic_add!(torc_created, UInt64(1)) : nothing
    
    if !isnothing(callback)
        cb_task = create_cb_task(callback, counted, task[:level])
        counted ? atomic_add!(torc_created, UInt64(1)) : nothing
        task[:cbtask] = cb_task
    else
        task[:cbtask] = nothing
    
    end

    task_f = Task(task); task[:myfuture] = pointer_from_objref(task_f)
    rank == qid ? enqueue(task[:level], task) : begin
        task[:type] = "enqueue"
        MPI.send(task, qid, TORC_SERVER_TAG, ctx.comm)
    end

    task_f
end

function create_cb_task(f, counted, level)
    parent = _torc_tls_get_curr_task()
    atomic_add!(parent[:deps], UInt64(1)) 

    Dict(
        :f => f,
        :counted => counted,
        :deps => Atomic{UInt64}(0),
        :homenode => ctx.rank,
        :parent => pointer_from_objref(parent),
        :level => min(parent[:level] + 1, TORC_QUEUE_LEVELS),
        :out => nothing,
        :args => (),
        :kwargs => NamedTuple()
    )   
end

function create_task(f, callback, async_callback, counted, args...; kwargs...)
    parent = _torc_tls_get_curr_task()
    atomic_add!(parent[:deps], UInt64(1)) 

    Dict(
        :f => f,
        :callback => callback,
        :async_callback => async_callback,
        :counted => counted,
        :deps => Atomic{UInt64}(0),
        :completed => ConcurrentVector{Dict{Symbol, Any}}(),
        :homenode => ctx.rank,
        :parent => pointer_from_objref(parent),
        :level => min(parent[:level] + 1, TORC_QUEUE_LEVELS),
        :out => nothing,
        :args => args,
        :kwargs => kwargs,
    )
end

function worker(torc_id)
    _torc_tls_set_id(torc_id)
    
    while true 
        task = dequeue()
        
        if isnothing(task)
            break
        end

        if isempty(task)
            if ctx.num_procs > 1 && TORC_STEALING_ENABLED
                task = steal()
                if task[:type] == "nowork"
                    sleep(TORC_WORKER_YIELDTIME)
                    continue
            else
                sleep(TORC_WORKER_YIELDTIME)
                continue     
            end
        end

        work(task)
    
    end
end

function work(task)
    _torc_tls_get_curr_task(task)

    func = task[:f]; args = task[:args]; kwargs = tasks[:kwargs] 
    y = func(args...;  kwargs...) # unpacking of args into individual args
    
    # phadjido performs a deepcopy here. I consider this unnecessary because the global task queue always holds a reference to the task's dict,
    # including its :out field. the object will continue to exist even after this function's scope ends. The GC will not destroy it
    # due to the existing reference, regardless of whether the result (y) is a primitive type (copied automatically) 
    # or a composite object (see object_ex.jl toy example)
    task[:out] = y 

    if ctx.rank == task[:homenode]
        
        parent = unsafe_pointer_to_objref(Ptr{UInt64}(task[:parent])) 
        atomic_sub!(parent[:deps], UInt64(1)) 
        push![parent[:completed], task]

        !isnothing(task[:callback]) ? exec_task_callback(task) : nothing
    else
        task[:type] = "answer"; dest = task[:homenode]
        # keep only the essential fields for the server thread on the home node
        # type → label identifying the message
        # mytask → pointer to the original task dictionary
        # out → → the result of the completed task
        filter!((k, v) -> k in (:type, :mytask, :out), task) 
        
        MPI.send(task, dest = dest, tag = TORC_SERVER_TAG)
    end

    task[:counted] ? atomic_add!(torc_executed, UInt64(1)) : nothing

end

function server_thread()
    _torc_tls_set_id(Threads.nthreads())
    global torc_exit_flag = false
    lock(server_thread_init) do
        notify(server_thread_init)
    end

    while true

        while true
            flag, status = MPI.Iprobe(MPI.ANY_SOURCE, TORC_SERVER_TAG, ctx.comm; status = status)[0]
            flag ? break : nothing
            torc_exit_flag ? return : sleep(TORC_SERVER_YIELDTIME)
        end

        src_rank = MPI.Get_source(status); src_tag = MPI.Get_tag(status)
        task, _ = MPI.recv(src_rank, src_tag, ctx.comm; status = status)

        @match task[:type] begin 
            "exit" => begin
                global torc_exit_flag = true
                # _torc_finalize(torc_num_workers)
                return
            end

            "enqueue" => begin
                task[:source_rank] = src_rank; task[:source_tag] = src_tag
                enqueue(task[:level], task)
            end

            "answer" => begin
                # phadjido performs deepcopy here (task[:mytask]) as well. I think it's unnecessary for the same reason as above
                native_task = unsafe_pointer_to_objref(Ptr{UInt64}(task[:mytask]))
                native_task[:out] = task[:out]
                parent = unsafe_pointer_to_objref(Ptr{UInt64}(native_task[:parent]))
                atomic_sub!(parent[:deps], UInt64(1))      
                
                !isnothing(task[:callback]) ? exec_task_callback(task) : nothing

            end

            "steal" => begin
                @match dequeue_steal() begin
                    nothing => begin
                        push!(torc_queue[TORC_QUEUE_LEVELS + 1], nothing)
                        Dict(:type => "nowork") 
                    end

                    task::Dict if isempty(task) => begin
                        task[:type] = "nowork"
                        task
                    end

                    task::Dict => begin
                        task[:type] = "stolen"
                        task
                    end
                end |> t -> MPI.send(t, src_rank, src_tag, ctx.comm)
            end

            _ => begin
                println("Unknown task type: ", task[:type]) # TODO: add logger
            end
        end
    end
end

function exec_task_callback(task)
    cb_task = task[:cbtask]
    cb_task[:args] = unsafe_pointer_to_objref(Ptr{UInt64}(task[:myfuture]))

    task[:async_callback] ? enqueue(cb_task[:level], cb_task) : begin
        cb_task[:f](cb_task[:args])
        task[:counted] ? atomic_add!(torc_executed, UInt64(1)) : nothing
    end
end

# maybe not inline
@inline function enqueue(level::Int, task::Dict{Symbol, Any})
    push!(torc_queue[level], task)
end

function dequeue()
    for level in 1:TORC_QUEUE_LEVELS
        task = maybepopfirst!(torc_queue[level]) # -> returns (Some(T), nothing)
        if !isnothing(task)
            return something(task) 
        end
    end
    
    task = maybepopfirst!(torc_queue[TORC_QUEUE_LEVELS + 1])    
    if !isnothing(task) 
        return something(task)
    end
    # phadjido had sleep() in both functions, which caused x2 idle time - we keep sleep() only in the worker()
    Dict()
end

function dequeue_steal()
    for level in TORC_QUEUE_LEVELS:-1:1
        task = maybepopfirst!(torc_queue[level])
        if !isnothing(task) 
            return something(task)
        end
    end

    Dict()
end

function request_task()
    while true
        task = dequeue()
        isnothing(task) ? break : nothing

        if isempty(task)
            if ctx.num_procs > 1 && TORC_STEALING_ENABLED
                if task[:type] == "nowork"
                    sleep(TORC_WORKER_YIELDTIME)
                    break
                end
            else
                sleep(TORC_WORKER_YIELDTIME)
                break
            end
        end
        
        work(task)
    end
end

function wait(tasks = nothing; return_completed = false)
    !isnothing(tasks) || return waitspec(tasks, return_completed)
    waitall(return_completed)
end

function waitall(return_completed::Bool)
    main_task = _torc_tls_get_curr_task()

    while main_task[:deps][] > 0
        request_task()
    end

    _torc_tls_set_curr_task(main_task)
    return_completed ? [unsafe_pointer_to_objref(Ptr{UInt64}(task[:myfuture])) for task in main_task[:completed]] : nothing
end

function waitspec(tasks::Vector{Dict{Symbol, Any}}, return_completed::Bool)
    main_task = _torc_tls_get_curr_task()
    rec_tasks = Dict{Ptr{Nothing}, Bool}()
    pending_tasks = Task[]

    for task in tasks
        t = task.desc[:mytask]
        if !haskey(rec_tasks, t)
            rec_tasks[t] = true; push!(pending_tasks, t)
        else
            println("Duplicate task detected: $t — will be ignored")
        end
    end

    curr_completed_tasks = [task[:mytask] for task in main_task[:completed]]

    while !all(t -> t in curr_completed_tasks, pending_tasks)
        request_task()
        curr_completed_tasks = [task[:mytask] for task in main_task[:completed]]
    end

    _torc_tls_set_curr_task(main_task)
    return_completed ? [task for task in tasks if task.desc[:mytask] in curr_completed_tasks] : nothing
end

export init, launch, ctx, TORC_NUM_WORKERS, _torc_tls_get_id

end