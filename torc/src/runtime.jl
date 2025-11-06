module runtime

include("config.jl")    
using .config

include("mpi.jl")
import .dummyMPI: COMM, THREAD_MULTIPLE, COMM_WORLD, Barrier, Comm_rank, Comm_size, Query_thread

include("logger.jl")    
using Logging
import .logger:init_logger, set_logger_level

import Base: get

using ThreadPinning
using ConcurrentCollections

using Match
using Printf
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
    const TORC_COMM = MPI.Comm_dup(MPI.COMM_WORLD)
    const ctx = MPIContext(TORC_COMM, MPI.Comm_rank(TORC_COMM), MPI.Comm_size(TORC_COMM))
else
    # if MPI is not available, we fall back to a dummy (custom) MPI implementation.
    # this dummy provides the same interface (rank, size, barrier, etc.) but does not perform any inter-process communication 
    # it just allows the code to run in a single-node/process environment
    @warn "MPI module could not be imported, loading dummy MPI module."
    const ctx = MPIContext(dummyMPI.COMM_WORLD, dummyMPI.Comm_rank(dummyMPI.COMM_WORLD), dummyMPI.Comm_size(dummyMPI.COMM_WORLD))
end

const MPI_mod = HAS_MPI ? MPI : dummyMPI

TORC_STEALING_ENABLED = Ref(get(ENV, "TORC_STEALING", "False") == "True")
const TORC_SERVER_YIELDTIME = (arg = tryparse(Float64, get(ENV, "TORC_SERVER_YIELDTIME", "0.01"))) === nothing ? 0.01 : arg
const TORC_WORKER_YIELDTIME = (arg = tryparse(Float64, get(ENV, "TORC_WORKER_YIELDTIME", "0.01"))) === nothing ? 0.01 : arg
const TORC_NUM_WORKERS, TORC_USE_SERVER = ctx.num_procs == 1 ? (Threads.nthreads(), false) : (Threads.nthreads() - 1, true)

const torc_tls_id = fill(Int(-1), Threads.nthreads()) # maps the os-level thread IDs to the torc-assigned IDs
const torc_tls_curr_task = [Ref{Dict{Symbol, Any}}() for _ in 1:TORC_NUM_WORKERS]

const torc_queue = [ConcurrentQueue{Union{Dict{Symbol, Any}, Nothing}}() for _ in 1:(TORC_QUEUE_LEVELS)] 

const torc_executed = Threads.Atomic{UInt64}(0) 
const torc_created = Threads.Atomic{UInt64}(0)
const torc_stolen = Ref{UInt64}(0) 
const torc_stole = Threads.Atomic{UInt64}(0)
const torc_steal_attempts = Threads.Atomic{UInt64}(0)
const torc_last_qid = Threads.Atomic{UInt64}(0)
const torc_max_queue_depth = Threads.Atomic{UInt64}(0)

# event and not condition to ensure that if notify is called before wait, the waiting task won't miss the notification
# autoreset -> true, ensures that at most one task is released per notify,
# which is necessary because the event will be waited on twice (initialization && finalization)
const server_thread_lock = Threads.Event(true) 

const completed_tasks_lock = Threads.SpinLock()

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

# not type stable. maybe we should fall back to raw struct fields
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

@enum TaskState begin
    pending      
    running     
    completed    
end

const node_created_tasks = ConcurrentQueue{TorcTask}()
const node_tasks_pending_time = ConcurrentQueue{UInt64}()
const node_tasks_execution_time = ConcurrentQueue{UInt64}()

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
            :completed => Vector{Dict{Symbol, Any}}(),
            :state => running
        )   

        main_task[:mytask] = pointer_from_objref(main_task)
        _torc_tls_set_id(1); _torc_tls_set_curr_task(main_task)

    end

    if TORC_USE_SERVER
        ThreadPinning.@spawnat Threads.nthreads() server_thread()
        wait(server_thread_lock)

    end

    Threads.atomic_xchg!(torc_last_qid, ctx.rank * TORC_NUM_WORKERS)
end

function launch(func::Function)
    roles = Vector{Function}(undef, TORC_NUM_WORKERS)
    roles[1] = () -> (ctx.rank == 0 ? (func(); _finalize()) : worker(1))
    for i in 2:TORC_NUM_WORKERS
        roles[i] = () -> (worker(i))
    end

    ctx.rank != 0 || println(Crayon(foreground = :magenta)("TORCJULIA: main starts"))

    MPI_mod.Barrier(ctx.comm)
    # VERY IMPORTANT: there is an implicit barrier at the end of the @threads block.
    # That’s why, unlike the Python version, we also call finalize() here on the main thread of the master node.
    # If we called it as a separate call after launch(), the main thread would never reach it because of the implicit barrier.
    Threads.@threads :static for i in 1:TORC_NUM_WORKERS
        roles[i]()
    end

    _remote_workers_sync()
    
    ctx.rank == 0 && (task = _torc_tls_get_curr_task(); task[:state] = completed; _terminate_server_threads())

end

function submit(func, args...; qid = -1, callback = nothing, async_callback = true, counted = true, forced_node = false, kwargs...)
    # qid (when given by the user) corresponds to the ID of the MPI process that holds the desired queue
    if !(qid isa Integer)
        @error "submit: invalid qid value ($qid)" "qid must be an integer, -1 (default), or nothing"
        throw(ArgumentError("submit: invalid qid value ($qid)"))
    end
    
    if qid != -1 &&  (qid < 0 || qid >= ctx.num_procs)
        @error "submit: invalid qid value ($qid)" "qid must be between 0 and $(ctx.num_procs - 1) (the total number of MPI processes)"
        throw(ArgumentError("submit: invalid qid value ($qid)"))
    end

    task = create_task(func, callback, async_callback, counted, forced_node, args...; kwargs...)
    task[:mytask] = UInt64(pointer_from_objref(task))

    Threads.atomic_max!(torc_max_queue_depth, task[:level])

    # rr if the user didn't provide a specific node id
    if qid == -1
        _qid = Threads.atomic_add!(torc_last_qid, UInt64(1)) % (ctx.num_procs * TORC_NUM_WORKERS)
        qid = trunc(UInt64, _qid / TORC_NUM_WORKERS); task[:forced_node] = false
    end
    
    task[:cbtask] = !isnothing(callback) ? create_cb_task(callback, counted, task[:level]) : nothing

    counted ? Threads.atomic_add!(torc_created, UInt64(1 + (!isnothing(callback) ? 1 : 0))) : nothing

    task_f = TorcTask(task); task[:myfuture] = UInt64(pointer_from_objref(task_f))
    push!(node_created_tasks, task_f)

    ctx.rank == qid ? enqueue(task[:level], task) : begin
        task[:type] = "enqueue"
        MPI_mod.send(task, ctx.comm; dest = qid, tag = TORC_SERVER_TAG)
    end

    task_f
end

function create_task(f::Function, callback::Union{Function, Nothing}, async_callback::Bool, counted::Bool, forced_node::Bool, args...; kwargs...)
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
        :state => pending,
        :forced_node => forced_node ? true : false,
        :submit_t => time_ns(),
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
        :state => pending,
        :forced_node => false,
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
            if ctx.num_procs > 1 && TORC_STEALING_ENABLED[]
                task = steal()
                Threads.atomic_add!(torc_steal_attempts, UInt64(1))
                if task[:type] == "nowork"
                    sleep(TORC_WORKER_YIELDTIME)
                    continue
                else
                    task[:counted] ? Threads.atomic_add!(torc_stole, UInt64(1)) : nothing
                end
            else
                sleep(TORC_WORKER_YIELDTIME)
                continue
            end
        end

        ctx.num_procs > 1 ? sleep(TORC_TASK_YIELDTIME) : nothing
        task[:start_t] = time_ns()
        work(task)
    end
end

function work(task)
    _torc_tls_set_curr_task(task)

    task[:state] = running; func = task[:f]; args = task[:args]; kwargs = task[:kwargs] 
    y = func(args...;  kwargs...) # unpacking of args into individual args
    
    # phadjido performs a deepcopy here. I consider this unnecessary because node_created_tasks
    # already holds references to each task’s `TorcTask` object,
    # and every `TorcTask` object keeps a reference to its task dictionary via the `desc` field which also includes the `:out` field.
    # Therefore, the object persists beyond this function's scope, so the GC will not destroy it, 
    # whether the result (y) is a primitive (copied automatically) or a composite object 
    # (see object_ex.jl toy example).
    task[:out] = y
    task[:counted] ? Threads.atomic_add!(torc_executed, UInt64(1)) : nothing
    task[:end_t] = time_ns()

    handle_completed_task(task)
end

function handle_completed_task(task)
    if ctx.rank == task[:homenode]
        is_stolen = (get(task, :type, nothing) == "stolen")

        if is_stolen
            native_task = unsafe_pointer_to_objref(Ptr{UInt64}(task[:mytask]))
            native_task[:out] = task[:out]
            native_task[:start_t] = task[:start_t]; native_task[:end_t] = task[:end_t]
            parent = unsafe_pointer_to_objref(Ptr{UInt64}(native_task[:parent]))
            Threads.atomic_sub!(parent[:deps], UInt64(1))  
            lock(completed_tasks_lock); push!(parent[:completed], native_task); unlock(completed_tasks_lock)

            _capture_time_stats(native_task)
            
            !isnothing(native_task[:callback]) ? exec_task_callback(native_task) : nothing

            native_task[:state] = completed
        
        else
            parent = unsafe_pointer_to_objref(Ptr{UInt64}(task[:parent])) 
            Threads.atomic_sub!(parent[:deps], UInt64(1))
            lock(completed_tasks_lock); push!(parent[:completed], task); unlock(completed_tasks_lock)

            _capture_time_stats(task)
            
            !isnothing(task[:callback]) ? exec_task_callback(task) : nothing

            task[:state] = completed
        end

    else
        task[:type] = "answer"; dest = task[:homenode]
        # keep only the essential fields for the server thread on the home node
        # type → label identifying the message
        # mytask → pointer to the original task dictionary
        # out → the result of the completed task
        filter!(((k,_),) -> k in (:type, :mytask, :out, :start_t, :end_t), task)
        
        MPI_mod.send(task, ctx.comm; dest = dest, tag = TORC_SERVER_TAG)
    end
end

function steal()
    task = Dict(:type => "nowork"); request = Dict(:type => "steal")
    for node in filter(x -> x != ctx.rank, 0:ctx.num_procs - 1)
        torc_terminate_flag && return task

        MPI_mod.send(request, ctx.comm; dest = node, tag = TORC_SERVER_TAG)

        flag = false
        while !flag
            flag = MPI_mod.Iprobe(ctx.comm; source = node, tag = TORC_STEAL_RESPONSE_TAG)
            flag || sleep(TORC_WORKER_YIELDTIME)
        end

        response = MPI_mod.recv(ctx.comm; source = node, tag = TORC_STEAL_RESPONSE_TAG)

        response[:type] == "nowork" || return response
    end
    task
end

function server_thread()
    _torc_tls_set_id(Threads.nthreads())
    global torc_terminate_flag = false
    
    notify(server_thread_lock)
    
    while true
        flag, status = false, nothing
        while !flag
            flag, status = MPI_mod.Iprobe(ctx.comm, MPI_mod.Status; source = MPI_mod.ANY_SOURCE, tag = TORC_SERVER_TAG)
            flag || sleep(TORC_SERVER_YIELDTIME)
        end
        
        task = MPI_mod.recv(ctx.comm; source = status.source, tag = TORC_SERVER_TAG)

        @match task[:type] begin 
            "exit" => begin
                # notify the master node's server thread to terminate (TODO: find a better way to do this)
                ctx.rank == 1 && _notify_master_server_thread()
                break

            end

            "terminate" => begin
                global torc_terminate_flag = true
                # add TORC_NUM_WORKERS termination signals to the first level so that all worker threads are notified to terminate
                foreach(_ -> enqueue(UInt64(1), nothing), 1:TORC_NUM_WORKERS)
                
            end

            "enqueue" => begin
                enqueue(task[:level], task)

            end

            "answer" => begin
                # phadjido performs deepcopy here (task[:mytask]) as well. I think it's unnecessary for the same reason as above
                native_task = unsafe_pointer_to_objref(Ptr{UInt64}(task[:mytask]))
                native_task[:out] = task[:out]; native_task[:state] = completed
                native_task[:start_t] = task[:start_t]; native_task[:end_t] = task[:end_t]
                parent = unsafe_pointer_to_objref(Ptr{UInt64}(native_task[:parent]))
                Threads.atomic_sub!(parent[:deps], UInt64(1))  
                lock(completed_tasks_lock); push!(parent[:completed], native_task); unlock(completed_tasks_lock)

                _capture_time_stats(native_task)
                
                !isnothing(native_task[:callback]) ? exec_task_callback(task) : nothing

            end

            "steal" => begin
                task = dequeue_steal()
                # `task === nothing` means we popped the `nothing` marker that signals “no work”
                # to one of this node's workers. If we don't put it back, that worker will never
                # get the signal and will block, causing a deadlock during 
                t = isnothing(task) ? (enqueue(UInt64(1), nothing); Dict(:type => "nowork")) :
                begin
                    task[:type] = isempty(task) ? "nowork" : "stolen"
                    if task[:type] == "stolen" && task[:counted]
                        torc_stolen[] += 1
                    end
                    task
                end

                MPI_mod.send(t, ctx.comm; dest = status.source, tag = TORC_STEAL_RESPONSE_TAG)
                
            end

            "enable_stealing" => begin
                TORC_STEALING_ENABLED[] = true

            end

            "disable_stealing" => begin
                TORC_STEALING_ENABLED[] = false

            end

            _ => begin
                @warn "Unknown task type: $(task[:type])"
            end
        end
    end

    notify(server_thread_lock)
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
    for level in TORC_QUEUE_LEVELS:-1:1
        task_opt = maybepopfirst!(torc_queue[level])
        
        if !isnothing(task_opt)
            task = something(task_opt)
            if !(task isa Dict) || !task[:forced_node]
                return task
            else
                # push back because this task is pinned to a specific node and must not be stolen; reinserting prevents it from being lost
                enqueue(level, task) 
            end
        end
    end

    Dict()
end

function wait_tasks_scheduler_loop()
    while true
        task = dequeue()
        isnothing(task) ? break : nothing

        if isempty(task)
            if ctx.num_procs > 1 && TORC_STEALING_ENABLED[]
                task = steal()
                Threads.atomic_add!(torc_steal_attempts, UInt64(1))
                if task[:type] == "nowork"
                    sleep(TORC_WORKER_YIELDTIME)
                    break
                end
                task[:counted] ? Threads.atomic_add!(torc_stole, UInt64(1)) : nothing
            else
                sleep(TORC_WORKER_YIELDTIME)
                break
            end
        end

        ctx.num_procs > 1 ? sleep(TORC_TASK_YIELDTIME) : nothing
        task[:start_t] = time_ns()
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

function _waitspec(tasks::Vector{TorcTask}, return_completed::Bool; ref_task = nothing)
    main_task = isnothing(ref_task) ? _torc_tls_get_curr_task() : unsafe_pointer_to_objref(Ptr{UInt64}(ref_task))
    rec_tasks = Dict{UInt64, Bool}()
    pending_tasks = UInt64[]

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

function _remote_workers_sync()
    req = MPI_mod.Ibarrier(ctx.comm)
    
    flag = false
    while !flag
        flag = MPI_mod.Test(req)
        flag || sleep(TORC_WORKER_YIELDTIME)  
    end
end

function _terminate_nodes() 
    foreach(node -> MPI_mod.send(Dict(:type => "terminate"), ctx.comm; dest = node, tag = TORC_SERVER_TAG), 1:(ctx.num_procs - 1))
end

function _notify_master_server_thread()
    MPI_mod.send(Dict(:type => "exit"), ctx.comm; dest = 0, tag = TORC_SERVER_TAG)
end

function _terminate_server_threads()
    foreach(node -> MPI_mod.send(Dict(:type => "exit"), ctx.comm; dest = node, tag = TORC_SERVER_TAG), 1:(ctx.num_procs - 1))
end

function torc_finalize(MPI_finalize)
    TORC_USE_SERVER ? wait(server_thread_lock) : nothing
   
    _torc_stats(); torc_stolen[] = 0

    MPI_mod.Barrier(ctx.comm)
    MPI_finalize ? MPI_mod.Finalize() : nothing
end

function _finalize()
    # in the corresponding python func phadjido placed the termination signals 
    # in the first (0) level of the queue 
    # it works because after the main task completes, there are no more tasks, so worker threads 
    # eventually reach level 0 and find the termination signals. 
    # however, it is more logical to place them in the last level of the queue, 
    # since that level is intended for this
    global torc_terminate_flag = true
    foreach(_ -> enqueue(UInt64(1), nothing), 1:TORC_NUM_WORKERS) 
    ctx.num_procs > 1 ? _terminate_nodes() : nothing
end

function exec_task_callback(task)
    cb_task = task[:cbtask]
    cb_task[:args] = unsafe_pointer_to_objref(Ptr{UInt64}(task[:myfuture]))
    cb_task[:submit_t] = time_ns()

    # if the callback is async, submit it to the queue for later execution, otherwise execute it immediately
    task[:async_callback] ? enqueue(cb_task[:level], cb_task) : begin
        cb_task[:start_t] = time_ns(); cb_task[:f](cb_task[:args]); cb_task[:end_t] = time_ns()
        task[:counted] ? Threads.atomic_add!(torc_executed, UInt64(1)) : nothing
        _capture_time_stats(cb_task)
    end
end

function _agg_time_stats(pending_q, exec_q)
    agg(q) = begin
        _sum, _cnt = UInt64(0), UInt64(0)
        while true
            t = maybepopfirst!(q)
            isnothing(t) && break
            _sum += something(t)
            _cnt += 1
        end
        return _sum, _cnt
    end

    t1 = Threads.@spawn agg(pending_q)
    t2 = Threads.@spawn agg(exec_q)

    return fetch(t1), fetch(t2)
end

function _torc_stats()
    created = Threads.atomic_xchg!(torc_created, UInt64(0))
    executed = Threads.atomic_xchg!(torc_executed, UInt64(0))
    stole = Threads.atomic_xchg!(torc_stole, UInt64(0))
    steal_attempts = Threads.atomic_xchg!(torc_steal_attempts, UInt64(0))
    max_queue_depth = Threads.atomic_xchg!(torc_max_queue_depth, UInt64(0))

    (pending_sum, pending_cnt), (exec_sum, exec_cnt) = _agg_time_stats(node_tasks_pending_time, node_tasks_execution_time)

    _local = Float64[pending_sum, pending_cnt, exec_sum, exec_cnt]
    _global = ctx.num_procs > 1 ? MPI.Reduce(_local, +, 0, ctx.comm) : _local

    println(Crayon(foreground = :green)(
        @sprintf("TORCJULIA: node[%d]: created=%d, executed=%d, stole=%d, stolen=%d, steal_attempts=%d, max_queue_depth=%d",
                    ctx.rank, created, executed, stole, torc_stolen[], steal_attempts, max_queue_depth)
    ))

    MPI_mod.Barrier(ctx.comm)

    if ctx.rank == 0
        total_pending_sum, total_pending_cnt, total_exec_sum, total_exec_cnt = _global
        avg_pending = total_pending_cnt == 0 ? 0.0 : total_pending_sum / total_pending_cnt / 1e9
        avg_exec = total_exec_cnt == 0 ? 0.0 : total_exec_sum / total_exec_cnt / 1e9

       println(Crayon(foreground = :magenta)(
        @sprintf("TORCJULIA [tasks]:  average pending time=%.3f s, average execution time=%.3f s",
                avg_pending, avg_exec)
    ))
    end

    flush(stdout)
end

function _capture_time_stats(task)
    push!(node_tasks_pending_time, task[:start_t] - task[:submit_t])
    push!(node_tasks_execution_time, task[:end_t] - task[:start_t])
end

function spmd(func, args...; counted = true, return_completed = true,  kwargs...)
    # compared to the Python SPMD version, keyword arguments are also supported here (see test4.jl)
    for node in 0:ctx.num_procs - 1
        submit(func, args...; qid = node, counted = counted, kwargs...)
    end

    _waitall(return_completed)
end

function torc_map(func, iterables...; chunksize = 1, args = (), kwargs...)
    # parallel equivalent of Python's built-in map.
    # compared to the corresponding torcpy version (see test5.jl):
    # 1. supports additional positional arguments beyond the elements of the iterable 
    # 2. supports keyword arguments

    items = zip(iterables...)

    _wrapper = x -> func(x..., args...; kwargs...)
    
    futures = if chunksize == 1
        [submit(_wrapper, x) for x in items]
    else
        _ch_wrapper = ch -> [_wrapper(x) for x in ch]
        [submit(_ch_wrapper, ch) for ch in Iterators.partition(items, chunksize)]
    end
    
    _waitall(false)
    
    results = [result(t) for t in futures]
    chunksize == 1 ? results : vcat(results...)
end

function torc_starmap(func, iterable; chunksize = 1, args = (), kwargs...)
    # parallel equivalent of Python's built-in starmap
    # similar to map, but each element of the iterable is itself an iterable 
    # whose elements are unpacked as args to the function.
    # data = [(1,2), (3,4)]: starmap(func, data) -> [func(1,2), func(3,4)]
    # + supports extra positional and keyword arguments
   items = iterable isa AbstractArray ? iterable : Base.Generator(x -> x, iterable)

    _wrapper = x -> func(x..., args...; kwargs...)
    
   futures = if chunksize == 1
        [submit(_wrapper, x) for x in items]
    else
        _ch_wrapper = ch -> [_wrapper(x) for x in ch]
        [submit(_ch_wrapper, ch) for ch in Iterators.partition(items, chunksize)]
    end

    _waitall(false)
    
    results = [result(t) for t in futures]
    chunksize == 1 ? results : vcat(results...)
end

mutable struct AsyncResult
    tasks::Vector{TorcTask}
end

@inline function ready(ar::AsyncResult)
    all(t -> t.desc[:state] == completed, ar.tasks)
end

function wait_map(ar::AsyncResult)
    _waitspec(ar.tasks, false)
end

function get(ar::AsyncResult)
    _waitspec(ar.tasks, false)
    results = [result(t) for t in ar.tasks]
    all(x -> isa(x, AbstractArray), results) ? collect(Iterators.flatten(results)) : results
end

function torc_map_async(func, iterables...; chunksize = 1, args = (), callback = nothing, kwargs...)
    items = zip(iterables...) 

    _wrapper = x -> func(x..., args...; kwargs...)

    futures = if chunksize == 1
        [submit(_wrapper, x) for x in items]
    else
        _ch_wrapper = ch -> [_wrapper(x) for x in ch]
        [submit(_ch_wrapper, ch) for ch in Iterators.partition(items, chunksize)]
    end

    if !isnothing(callback)
        function _exec_cb(ref_task, tasks, cb)
            _waitspec(tasks, false; ref_task = ref_task)
            res = [result(t) for t in tasks]
            res = all(x -> isa(x, AbstractArray), res) ? vcat(res...) : res
            cb(res)
        end
        ref_task = _torc_tls_get_curr_task()[:mytask]; _node = ctx.rank
        submit(_exec_cb, ref_task, futures, callback, qid =_node, forced_node = true)
    end

    AsyncResult(futures)

end

function torc_starmap_async(func, iterable; chunksize = 1, args = (), callback = nothing, kwargs...)
    items = iterable isa AbstractArray ? iterable : Base.Generator(x -> x, iterable)

    _wrapper = x -> func(x..., args...; kwargs...)

    futures = if chunksize == 1
        [submit(_wrapper, x) for x in items]
    else
        _ch_wrapper = ch -> [_wrapper(x) for x in ch]
       [submit(_ch_wrapper, ch) for ch in Iterators.partition(items, chunksize)]
    end

    if !isnothing(callback)
        function _exec_cb(ref_task, tasks, cb)
            _waitspec(tasks, false; ref_task = ref_task)
            res = [result(t) for t in tasks]
            res = all(x -> isa(x, AbstractArray), res) ? vcat(res...) : res
            cb(res)
        end
        ref_task = _torc_tls_get_curr_task()[:mytask]; _node = ctx.rank
        submit(_exec_cb, ref_task, futures, callback, qid =_node, forced_node = true)
    end

    AsyncResult(futures)

end

function torc_reduce(func, data; chunksize = nothing, direction = :column, mode = "1d", args = (), kwargs...)
    # performs associative reductions. supports 1D/2D (2D: supported only for matrices) reductions on vectors or matrices (row-wise or column-wise)
    # (producing scalars or vectors) (see test7.jl)
    mode == "2d" && isa(data, AbstractVector) && throw(ArgumentError("2D reduction requires a matrix."))
    ndim = isa(data, AbstractVector) ? 1 : (direction === :column ? size(data, 1) : size(data, 2))
    chunksize = something(chunksize, max(cld(ndim, ctx.num_procs * TORC_NUM_WORKERS), 1))

    local_reduce(x) = begin
        if isa(x, AbstractVector)
            acc = x[1]
            @inbounds for i in 2:length(x)
                acc = func(acc, x[i], args...; kwargs...)
            end
            return acc
        else
            rows, cols = size(x)
            if direction === :column
                acc = [x[1, j] for j in 1:cols]
                @inbounds for j in 1:cols
                    @simd for i in 2:rows
                        acc[j] = func(acc[j], x[i,j], args...; kwargs...)
                    end
                end
            else
                acc = [x[i, 1] for i in 1:rows]
                @inbounds for i in 1:rows
                    @simd for j in 2:cols
                        acc[i] = func(acc[i], x[i,j], args...; kwargs...)
                    end
                end
            end
            return acc
        end
    end

    current = data
    while true
        len = isa(current, AbstractVector) ? length(current) :
              (direction === :column ? size(current, 1) : size(current, 2))

        if len ≤ chunksize
            res = len == 1 ? (current isa AbstractVector ? current[1] :
                               direction === :column ? current[1, :] : current[:, 1]) :
                  local_reduce(current)
            break
        end

        if current isa AbstractVector
            @views chunks = [current[i:min(i+chunksize-1, len)] for i in 1:chunksize:len]
        elseif direction === :column
            @views chunks = [current[i:min(i+chunksize-1, len), :] for i in 1:chunksize:len]
        else
            @views chunks = [current[:, i:min(i+chunksize-1, len)] for i in 1:chunksize:len]
        end

        futures = submit.(local_reduce, chunks)
        _waitall(false)
        partials = result.(futures)

        if all(p -> p isa AbstractVector, partials)
            current = direction === :column ? vcat(reshape.(partials, 1, :)...) :
                                             hcat(reshape.(partials, :, 1)...)
        else
            current = partials  
        end
    end

    # second step of 2d reduction > from vector to scalar
    if mode == "2d"
        while length(res) > chunksize
            chunks = [@view res[i:min(i+chunksize-1, length(res))] for i in 1:chunksize:length(res)]
            futures = submit.(local_reduce, chunks)
            _waitall(false)
            res = result.(futures)
        end
        res = res isa AbstractVector ? (length(res) == 1 ? res[1] : local_reduce(res)) : res
    end

    return res
end

function torc_mapReduce(map_func, reduce_func, iterables...; chunksize = 1, args = (), kwargs...)
    # 1 -> map
    map_items = torc_map(map_func, iterables...; chunksize = chunksize, args = args, kwargs...)
    # 2 -> reduce
    torc_reduce(reduce_func, map_items; chunksize = chunksize, args = args, kwargs...)
end

function torc_filter(func, iterables...; chunksize = 1, args = (), kwargs...)
    items = zip(iterables...)
    _type = typeof(iterables[1])
    _constr = _type <: AbstractArray ? collect : _type

    _wrapper = chunksize == 1 ? (x -> func(x..., args...; kwargs...) ? x : nothing) :
        (ch -> begin out = Any[]; for x in ch func(x..., args...; kwargs...) && push!(out, x); end; out end)

    futures = chunksize == 1 ? [submit(_wrapper, x) for x in items] :
                              [submit(_wrapper, ch) for ch in Iterators.partition(items, chunksize)]
                
    _waitall(false)

    results = [result(t) for t in futures]
    _constr(chunksize == 1 ? filter(!isnothing, results) : vcat(results...))
end

function torc_mapPairs(func, xs, ys; chunksize = 1, args = (), kwargs...)
    nx, ny = length(xs), length(ys)
    results = Array{Any}(undef, nx, ny)
    
    idx_pairs = Iterators.product(1:nx, 1:ny)
    chunks = chunksize == 1 ? [(i,) for i in idx_pairs] : Iterators.partition(idx_pairs, chunksize)

    futures = [submit(ch -> [func(xs[i], ys[j], args...; kwargs...) for (i,j) in ch], ch) for ch in chunks]
    _waitall(false)

    for (val, (i,j)) in zip(Iterators.flatten(result.(futures)), idx_pairs)
        results[i,j] = val
    end

    results
end

function torc_mapPairsReduce(map_func, reduce_func, xs, ys; chunksize = 1, direction = :column, mode = "1d", args = (), kwargs...)
    # 1 -> pairs from map
    mapPair_mat = torc_mapPairs(map_func, xs, ys; chunksize = chunksize, args = args, kwargs...)
    # 2 -> reduce
    torc_reduce(reduce_func, mapPair_mat; chunksize = chunksize, direction = direction, mode = mode, args = args, kwargs...)
end

function _enable_stealing_()
    # WARNING: deprecated (buggy)
    spmd(() -> (TORC_STEALING_ENABLED[] = true), counted = false)
end

function _disable_stealing_()
     # WARNING: deprecated (buggy)
    spmd(() -> (TORC_STEALING_ENABLED[] = false), counted = false)
end

function _enable_stealing()
    TORC_STEALING_ENABLED[] = true
    foreach(node -> MPI_mod.send(Dict(:type => "enable_stealing"), ctx.comm; dest = node, tag = TORC_SERVER_TAG), 1:(ctx.num_procs - 1))
end

function _disable_stealing()
    TORC_STEALING_ENABLED[] = false
    foreach(node -> MPI_mod.send(Dict(:type => "disable_stealing"), ctx.comm; dest = node, tag = TORC_SERVER_TAG), 1:(ctx.num_procs - 1))
end

function gettime()
    # compatibility with torc
    time()
end

    
end