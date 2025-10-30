module runtime

include("config.jl")    
using .config

include("mpi.jl")
import .dummyMPI: COMM, THREAD_MULTIPLE, COMM_WORLD, Barrier, Comm_rank, Comm_size, Query_thread

include("logger.jl")    
using Logging
import .logger:init_logger, set_logger_level

using ThreadPinning
using ConcurrentCollections

using Match
using Crayons

const HAS_MPI = try
    @eval using MPI
    true
catch
    false
end

logger.init_logger(Logging.Debug)

struct MPIContext
    comm::Any
    rank::UInt64
    num_procs::UInt64
end

if HAS_MPI
    @debug "MPI module was successfully imported"
    MPI.Init_thread(MPI.THREAD_MULTIPLE)
    const ctx = MPIContext(MPI.COMM_WORLD, MPI.Comm_rank(MPI.COMM_WORLD), MPI.Comm_size(MPI.COMM_WORLD))
else
    # if MPI is not available, we fall back to a dummy (custom) MPI implementation.
    # this dummy provides the same interface (rank, size, barrier, etc.) but does not perform any inter-process communication 
    # it just allows the code to run in a single-node/process environment
    @warn "MPI module could not be imported, loading dummy MPI module."
    const ctx = MPIContext(dummyMPI.COMM_WORLD, dummyMPI.Comm_rank(dummyMPI.COMM_WORLD), dummyMPI.Comm_size(dummyMPI.COMM_WORLD))
end

const MPI_mod = HAS_MPI ? MPI : dummyMPI

const TORC_STEALING_ENABLED = get(ENV, "TORC_STEALING", "False") == "True"
const TORC_SERVER_YIELDTIME = (arg = tryparse(Float64, get(ENV, "TORC_SERVER_YIELDTIME", "0.01"))) === nothing ? 0.01 : arg
const TORC_WORKER_YIELDTIME = (arg = tryparse(Float64, get(ENV, "TORC_WORKER_YIELDTIME", "0.01"))) === nothing ? 0.01 : arg
const TORC_NUM_WORKERS, TORC_USE_SERVER = ctx.num_procs == 1 ? (Threads.nthreads(), false) : (Threads.nthreads() - 1, true)

const torc_tls_id = fill(Int(-1), Threads.nthreads()) # maps the os-level thread IDs to the torc-assigned IDs
const torc_tls_curr_task = [Ref{Dict{Symbol, Any}}() for _ in 1:Threads.nthreads()]

const torc_queue = [ConcurrentQueue{Union{Dict{Symbol, Any}, Nothing}}() for _ in 1:(TORC_QUEUE_LEVELS)] 

const torc_executed = Threads.Atomic{UInt64}(0)
const torc_created = Threads.Atomic{UInt64}(0)
const torc_last_qid = Ref{UInt64}(0) 
const server_thread_completion = Threads.Atomic{Bool}(false)

const server_thread_lock = Threads.Condition()
const completed_tasks_lock = Threads.SpinLock()
const qid_update_lock = Threads.SpinLock()

@inline function _torc_tls_get_id()
    torc_tls_id[Threads.threadid()]
end

@inline function _torc_tls_set_id(id)
    torc_tls_id[Threads.threadid()] = id
end

@inline function _torc_tls_get_curr_task()
    torc_tls_curr_task[Threads.threadid()][]
end

@inline function _torc_tls_set_curr_task(task::Dict{Symbol, Any})
    torc_tls_curr_task[Threads.threadid()][] = task
end

mutable struct TorcTask
    desc::Dict{Symbol,Any}   
end

@inline input(task::TorcTask) = task.desc[:args]

@inline kw_input(task::TorcTask) = task.desc[:kwargs]

@inline result(task::TorcTask) = task.desc[:out]

function Base.finalize(task::TorcTask)
    if haskey(task.desc, :parent)
        delete!(task.desc, :parent)
    end
    if haskey(task.desc, :myfuture)
        delete!(task.desc, :myfuture)
    end
    if haskey(task.desc, :args)
        delete!(task.desc, :args)
    end
    if haskey(task.desc, :kwargs)
        delete!(task.desc, :kwargs)
    end
    empty!(task.desc) 
end

const node_created_tasks = ConcurrentQueue{TorcTask}()

function init()
    if ctx.rank == 0

        provided = MPI_mod.Query_thread()
        

        @warn "MPI.Query_thread returns $(parse(Int, match(r"\d+", string(provided)).match))"

        if provided < MPI_mod.THREAD_MULTIPLE
            @warn "Warning: MPI.Query_thread returns $provided < $(MPI_mod.THREAD_MULTIPLE)"
        else
            @warn "Info: MPI.Query_thread returns MPI.THREAD_MULTIPLE"
        end

        main_task = Dict{Symbol, Any}(
            :deps   => Threads.Atomic{UInt64}(0),
            :parent => UInt64(0),
            :level  => UInt64(0),
            :completed => Vector{Dict{Symbol, Any}}()
        )   

        main_task[:mytask] = pointer_from_objref(main_task)
        _torc_tls_set_id(1); _torc_tls_set_curr_task(main_task)

    end

    if TORC_USE_SERVER
        ThreadPinning.@spawnat Threads.nthreads() server_thread()

        lock(server_thread_lock) do
            wait(server_thread_lock)
        end
    end

    torc_last_qid[] = ctx.rank * TORC_NUM_WORKERS
end

function launch(func::Function)
    num_workers = TORC_USE_SERVER ? Threads.nthreads() - 1 : Threads.nthreads()
    roles = Vector{Function}(undef, num_workers)
    roles[1] = () -> (ctx.rank == 0 ? (func(); _finalize()) : worker(1))
    for i in 2:num_workers
        roles[i] = () -> (worker(i))
    end

    ctx.rank != 0 || println(Crayon(foreground = :green)("TORCJULIA: main starts"))

    MPI_mod.Barrier(ctx.comm)
    # VERY IMPORTANT: there is an implicit barrier at the end of the @threads block.
    # That’s why, unlike the Python version, we also call finalize() here on the main thread of the master node.
    # If we called it as a separate call after launch(), the main thread would never reach it because of the implicit barrier.
    Threads.@threads :static for i in 1:num_workers
        roles[i]()
    end 
end

function submit(func, args...; qid = -1, callback = nothing, async_callback = true, counted = true, kwargs...)
    # qid (when given by the user) corresponds to the ID of the MPI process that holds the desired queue
    if qid >= ctx.num_procs
        @error "submit: invalid qid value ($qid)" "qid must be less than $(ctx.num_procs) (the total number of MPI processes)"
        throw(ArgumentError("submit: invalid qid value ($qid)"))
    end

    if isnothing(qid)
        return
    end

    # rr if the user didn't provide a specific node id
    if qid == -1
        lock(qid_update_lock) do
            qid = torc_last_qid[]; torc_last_qid[] = qid == ctx.num_procs * TORC_NUM_WORKERS - 1 ? 0 : qid + 1
        end
        qid = trunc(UInt64, qid / TORC_NUM_WORKERS)
    end

    task = create_task(func, callback, async_callback, counted, args...; kwargs...)
    task[:mytask] = UInt64(pointer_from_objref(task))

    counted ? Threads.atomic_add!(torc_created, UInt64(1)) : nothing
    
    if !isnothing(callback)
        cb_task = create_cb_task(callback, counted, task[:level])
        counted ? Threads.atomic_add!(torc_created, UInt64(1)) : nothing
        task[:cbtask] = cb_task
    else
        task[:cbtask] = nothing
    
    end

    task_f = TorcTask(task); task[:myfuture] = UInt64(pointer_from_objref(task_f))
    push!(node_created_tasks, task_f)

    ctx.rank == qid ? enqueue(task[:level], task) : begin
        task[:type] = "enqueue"
        MPI_mod.send(task, qid, TORC_SERVER_TAG, ctx.comm)
    end

    task_f
end

function create_task(f::Function, callback::Union{Function, Nothing}, async_callback::Bool, counted::Bool, args...; kwargs...)
    parent = _torc_tls_get_curr_task()
    Threads.atomic_add!(parent[:deps], UInt64(1)) 

    Dict(
        :f => f,
        :callback => callback,
        :async_callback => async_callback,
        :counted => counted,
        :deps => Threads.Atomic{UInt64}(0),
        :completed => Vector{Dict{Symbol, Any}}(),
        :homenode => ctx.rank,
        :parent => UInt64(pointer_from_objref(parent))  ,
        :level => min(parent[:level] + 1, TORC_QUEUE_LEVELS),
        :out => nothing,
        :args => args,
        :kwargs => kwargs,
    )
end

function create_cb_task(f::Function, counted::Bool, level::UInt64)
    parent = _torc_tls_get_curr_task()
    Threads.atomic_add!(parent[:deps], UInt64(1)) 

    Dict(
        :f => f,
        :counted => counted,
        :deps => Threads.Atomic{UInt64}(0),
        :homenode => ctx.rank,
        :parent => UInt64(pointer_from_objref(parent)),
        :level => level,
        :out => nothing,
        :args => (),
        :kwargs => NamedTuple()
    )   
end

function worker(torc_id)
    _torc_tls_set_id(torc_id)
    while true
        task = dequeue()
        isnothing(task) ? break : nothing

        if isempty(task)
            if ctx.num_procs > 1 && TORC_STEALING_ENABLED
                if task[:type] == "nowork"
                    sleep(TORC_WORKER_YIELDTIME)
                    continue
                end
            else
                sleep(TORC_WORKER_YIELDTIME)
                continue
            end
        end

        ctx.num_procs > 1 ? sleep(TORC_TASK_YIELDTIME) : nothing
        work(task)
    end
end

function work(task)
    _torc_tls_set_curr_task(task)

    func = task[:f]; args = task[:args]; kwargs = task[:kwargs] 
    y = func(args...;  kwargs...) # unpacking of args into individual args
    
    # phadjido performs a deepcopy here. I consider this unnecessary because node_created_tasks
    # already holds references to each task’s `TorcTask` object,
    # and every `TorcTask` object keeps a reference to its task dictionary via the `desc` field which also includes the `:out` field.
    # Therefore, the object persists beyond this function's scope, so the GC will not destroy it, 
    # whether the result (y) is a primitive (copied automatically) or a composite object 
    # (see object_ex.jl toy example).
    task[:out] = y 
    task[:counted] ? Threads.atomic_add!(torc_executed, UInt64(1)) : nothing

    if ctx.rank == task[:homenode]
        parent = unsafe_pointer_to_objref(Ptr{UInt64}(task[:parent])) 
        Threads.atomic_sub!(parent[:deps], UInt64(1))
        lock(completed_tasks_lock) do
            push!(parent[:completed], task)
        end
        !isnothing(task[:callback]) ? exec_task_callback(task) : nothing

    else
        task[:type] = "answer"; dest = task[:homenode]
        # keep only the essential fields for the server thread on the home node
        # type → label identifying the message
        # mytask → pointer to the original task dictionary
        # out → the result of the completed task
        filter!(((k, v),) -> k in (:type, :mytask, :out), task)
    
        MPI_mod.send(task, dest, TORC_SERVER_TAG, ctx.comm)
    end

end

function server_thread()
    _torc_tls_set_id(Threads.nthreads())
    global torc_exit_flag = false
    
    lock(server_thread_lock) do
        notify(server_thread_lock)
    end
    
    while true
        flag, status = false, nothing
        while !flag
            flag, status = MPI_mod.Iprobe(ctx.comm, MPI_mod.Status; source = MPI_mod.ANY_SOURCE, tag = MPI_mod.ANY_TAG)
            flag || sleep(TORC_SERVER_YIELDTIME)
        end

        task = MPI_mod.recv(ctx.comm; source = status.source, tag = TORC_SERVER_TAG)

        @match task[:type] begin 
            "exit" => begin
                global torc_exit_flag = true
                
                # add TORC_NUM_WORKERS termination signals to the last level so that all worker threads are notified to exit
                ctx.rank != 0 && foreach(_ -> enqueue(UInt64(1), nothing), 1:TORC_NUM_WORKERS)

                # notify the master node's server thread to exit (TODO: find a better way to do this)
                ctx.rank == 1 && _notify_master_server_thread()
                
                break
            end

            "enqueue" => begin
                enqueue(task[:level], task)
            end

            "answer" => begin
                # phadjido performs deepcopy here (task[:mytask]) as well. I think it's unnecessary for the same reason as above
                native_task = unsafe_pointer_to_objref(Ptr{UInt64}(task[:mytask]))
                native_task[:out] =  task[:out]
                parent = unsafe_pointer_to_objref(Ptr{UInt64}(native_task[:parent]))
                Threads.atomic_sub!(parent[:deps], UInt64(1))  
                lock(completed_tasks_lock); push!(parent[:completed], native_task); unlock(completed_tasks_lock)
                
                !isnothing(native_task[:callback]) ? exec_task_callback(task) : nothing

            end

            "steal" => begin
                task = dequeue_steal()
                t = task === nothing ? (push!(torc_queue[UInt64(1)], nothing); Dict(:type=>"nowork")) :
                    (task[:type] = isempty(task) ? "nowork" : "stolen"; task)
                MPI_mod.send(t, src_rank, src_tag, ctx.comm)
            end

            _ => begin
                @warn "Unknown task type: $(task[:type])"
            end
        end
    end

    Threads.atomic_xchg!(server_thread_completion, true)
    lock(server_thread_lock) do
        notify(server_thread_lock)
    end
end

function map(func, iterable; chunksize = 1, args = (), kwargs...)
    # parallel equivalent of Python's built-in map (it supports only one iterable argument though: for multiple iterables -> starmap()).
    # compared to the corresponding torcpy version (see test5.jl):
    # 1. supports additional positional arguments beyond the elements of the iterable 
    # 2. supports keyword arguments

    items = collect(iterable)
    task = x -> func(x, args...; kwargs...)

    if chunksize == 1
        futures = [submit(task, x) for x in items]
    else
        chunks = [items[i:min(i + chunksize - 1, end)] for i in 1:chunksize:length(items)]
        futures = [submit(ch -> [task(x) for x in ch], ch) for ch in chunks]
    end

    torc_wait()
    results = [result(t) for t in futures]

    chunksize == 1 ? results : [item for chunk in results for item in chunk]
end

function starmap(func, iterable; chunksize = 1, args = (), kwargs...)
    # parallel equivalent of Python's built-in starmap
    # similar to map, but each element of the iterable is itself an iterable 
    # whose elements are unpacked as args to the function.
    # data = [(1,2), (3,4)]: starmap(func, data) -> [func(1,2), func(3,4)]
    # + supports extra positional and keyword arguments
    items = collect(iterable)
    task = x -> func(x..., args...; kwargs...)  

    if chunksize == 1
        futures = [submit(task, x) for x in items]
    else
        futures = [items[i:min(i + chunksize - 1, end)] for i in 1:chunksize:length(items)]
        futures = [submit(ch -> [task(x) for x in ch], ch) for ch in chunks]
    end

    torc_wait()
    results = [result(t) for t in futures]
    chunksize == 1 ? results : [item for chunk in results for item in chunk]
end

function reduce(func, iterable; chunksize = nothing, direction = :row, args = (), kwargs...)
    # performs associative reductions. supports 1D reductions on vectors or matrices (row-wise or column-wise)
    # (producing scalars or vectors) (see test7.jl) -> TODO: 2D reduction 
    data = collect(iterable)
    is1d = isa(data, AbstractVector)
    idxs = is1d ? eachindex(data) : axes(data, 1)
    n = length(idxs)

    chunksize = isnothing(chunksize) ? cld(n, ctx.num_procs * TORC_NUM_WORKERS) : chunksize

    function _local_reduce(chunk)
        if is1d
            if length(chunk) == 1
                return chunk[first(eachindex(chunk))]
            else
                return Base.reduce((x, y) -> func.(x, y, args...; kwargs...), chunk)
            end
        else
            if direction == :column
                acc = copy(chunk[1, :])
                for r in Iterators.drop(axes(chunk, 1), 1)
                    acc .= func.(acc, chunk[r, :], args...; kwargs...)
                end
            else
                acc = copy(chunk[:, 1])
                for c in Iterators.drop(axes(chunk, 2), 1)
                    acc .= func.(acc, chunk[:, c], args...; kwargs...)
                end
            end
            return acc
        end
    end

    function _reduce(items)
        len_items = is1d ? length(items) : (direction == :column ? size(items, 1) : size(items, 2))
        if len_items <= chunksize
            if is1d
                return len_items == 1 ? items[first(eachindex(items))] : _local_reduce(items)
            else
                if len_items == 1
                    return direction == :column ? items[first(axes(items,1)), :] : items[:, first(axes(items,2))]
                else
                    return _local_reduce(items)
                end
            end
        end

        chunks = if is1d
            [@view items[i:min(i+chunksize-1, last(eachindex(items)))] for i in first(eachindex(items)):chunksize:last(eachindex(items))]
        else
            if direction == :column
                [@view items[i:min(i+chunksize-1, last(axes(items,1))), :] for i in first(axes(items,1)):chunksize:last(axes(items,1))]
            else
                [@view items[:, i:min(i+chunksize-1, last(axes(items,2)))] for i in first(axes(items,2)):chunksize:last(axes(items,2))]
            end
        end

        futures = [submit(_local_reduce, ch) for ch in chunks]
        torc_wait()
        
        partials = [result(f) for f in futures]

        if all(x -> x isa AbstractVector, partials)
            partials = direction == :column ? vcat(reshape.(partials, 1, :)...) : hcat(reshape.(partials, :, 1)...)
        end

        return _reduce(partials)
    end

    return _reduce(data)
end

function exec_task_callback(task)
    cb_task = task[:cbtask]
    cb_task[:args] = unsafe_pointer_to_objref(Ptr{UInt64}(task[:myfuture]))

    # if the callback is async, submit it to the queue for later execution, otherwise execute it immediately
    task[:async_callback] ? enqueue(cb_task[:level], cb_task) : begin
        cb_task[:f](cb_task[:args])
        task[:counted] ? Threads.Atomic_add!(torc_executed, UInt64(1)) : nothing
    end
end

# maybe not inline
@inline function enqueue(level::UInt64, task::Union{Dict{Symbol, Any}, Nothing})
    push!(torc_queue[level], task)
end

function dequeue()
    # try to get a task from innermost to outermost level
    # (innermost tasks have highest priority and the idea is to remain local to the node that submitted them)
    for level in 1:TORC_QUEUE_LEVELS
        task = maybepopfirst!(torc_queue[level]) # -> returns (Some(T), nothing)
        if !isnothing(task)
            return something(task) 
        end
    end    
    Dict()
    # phadjido had sleep() in both functions, which caused x2 idle time - we keep sleep() only in the _task_scheduler_loop()
end

function dequeue_steal()
    # try to get a task from outermost to innermost level
    # (idea is to steal from remote nodes the finer-grained tasks) 
    # NOTE: may be changed later to a more complex stealing strategy
    for level in TORC_QUEUE_LEVELS:-1:1
        task = maybepopfirst!(torc_queue[level])
        if !isnothing(task) 
            return something(task)
        end
    end

    Dict()
end

function wait_tasks_scheduler_loop()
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

        ctx.num_procs > 1 ? sleep(TORC_TASK_YIELDTIME) : nothing
        work(task)
    end
end

function torc_wait(tasks = nothing; return_completed = false)
    isnothing(tasks) || return _waitspec(tasks, return_completed)
    _waitall(return_completed)
end

function _waitall(return_completed::Bool)
    main_task = _torc_tls_get_curr_task()

   # the thread executing the task that called wait() becomes a worker thread until all its child tasks have completed
    while main_task[:deps][] > 0
        wait_tasks_scheduler_loop()
    end

    _torc_tls_set_curr_task(main_task)

    # [Bug] In the Python version, phadjido always returns None when waitall() is called from wait(),
    # because the as_completed argument is always False, making completed_tasks None
    # even if waitall(as_completed = true) is called, the returned list contains copies of the dictionaries
    # of completed tasks, not the actual Task objects

    # phadjido also provides an as_completed() function that calls waitall(as_completed = true)
    # and returns the completed tasks as Task objects
    # however, these are NEW Task objects created from copies of the completed task dictionaries,
    # not the original Task objects created at submit()

    # This behavior is incompatible with python's concurrent.futures.wait(), which returns the actual Future objects
    # (see /examples/futures_wait.py).

    # [Fix] In the julia version, we return the actual Task objects
    # they can be accessed via the :myfuture field of each completed task dictionary, which holds a pointer
    # to the original Task object created at submit()
    return_completed ? [unsafe_pointer_to_objref(Ptr{UInt64}(task[:myfuture])) for task in main_task[:completed]] : nothing
end

function _waitspec(tasks::Vector{Dict{Symbol, Any}}, return_completed::Bool)
    main_task = _torc_tls_get_curr_task()
    rec_tasks = Dict{Ptr{Nothing}, Bool}()
    pending_tasks = TorcTask[]

    for task in tasks
        t = task.desc[:mytask]
        if !haskey(rec_tasks, t)
            rec_tasks[t] = true; push!(pending_tasks, t)
        else
            println("Duplicate task detected: $t — will be ignored")
        end
    end

    curr_completed_tasks = [task[:mytask] for task in main_task[:completed]]

    # the thread executing the task that called wait() becomes a worker thread until all the specified (child) tasks have completed
    while !all(t -> t in curr_completed_tasks, pending_tasks)
        wait_tasks_scheduler_loop()
        curr_completed_tasks = [task[:mytask] for task in main_task[:completed]]
    end

    _torc_tls_set_curr_task(main_task)

    # [BugFix] same as above in waitall()
    return_completed ? [task for task in tasks if task.desc[:mytask] in curr_completed_tasks] : nothing # condition -> avoid duplicates
end

function _terminate_nodes()
    foreach(node -> MPI_mod.send(Dict(:type => "exit"), node, TORC_SERVER_TAG, ctx.comm), 1:(ctx.num_procs - 1))
end

function _notify_master_server_thread()
    MPI_mod.send(Dict(:type => "exit"), 0, TORC_SERVER_TAG, ctx.comm)
end

function torc_finalize()
    if TORC_USE_SERVER
        lock(server_thread_lock) do
            while !server_thread_completion[]
                wait(server_thread_lock)
            end
        end
    end
    
    _torc_stats()
    
    MPI_mod.Barrier(ctx.comm)
    MPI_mod.Finalize()
end

function _finalize()
    # in the corresponding python func phadjido placed the termination signals 
    # in the first (0) level of the queue 
    # it works because after the main task completes, there are no more tasks, so worker threads 
    # eventually reach level 0 and find the termination signals. 
    # however, it is more logical to place them in the last level of the queue, 
    # since that level is intended for this.
    foreach(_ -> enqueue(UInt64(1), nothing), 1:TORC_NUM_WORKERS) 
    ctx.num_procs > 1 ? _terminate_nodes() : nothing
end

function _torc_stats()
    println(Crayon(foreground = :green)("TORCJULIA: node[$(ctx.rank)]: created=$(Threads.atomic_xchg!(torc_created, UInt64(0))),\
            executed=$(Threads.atomic_xchg!(torc_executed, UInt64(0)))"))
    flush(stdout)
end

function spmd(func, args...; counted = true, return_completed = true,  kwargs...)
    # compared to the Python SPMD version, keyword arguments are also supported here (see test4.jl)
    for node in 0:ctx.num_procs - 1
        submit(func, args...; qid = node, counted = counted, kwargs...)
    end

    torc_wait(return_completed = return_completed)
end
    
end