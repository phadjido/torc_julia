module torc

using ConcurrentCollections
using Base.Threads
using MPI



function hello()
    print("Hello World...!")
end


# constants
TORC_SERVER_TAG = 100
TORC_STEAL_RESPONSE_TAG = 101
TORC_TASK_YIELDTIME = 0.0001
TORC_QUEUE_LEVELS = 10

# environment variables
TORC_STEALING_ENABLED = false
TORC_SERVER_YIELDTIME = 0.01
TORC_WORKER_YIELDTIME = 0.1

# module data
# torc_q = 
ConcurrentQueue{Any}();

torc_q = [ConcurrentQueue{Any}() for i=1:TORC_QUEUE_LEVELS+1]

torc_num_threads = Threads.nthreads();
global torc_num_workers = -1

global torc_tls_curr_task_array = Array{Ptr}(undef, Threads.nthreads())
# torc_tls_id_array = [-1 for i=1:Threads.nthreads()]
# global torc_tls_id_array = [-1 for i=1:Threads.nthreads()]
global torc_tls_id_array = [0, 1, 2, 3, 4, 5, 6, 7]  
# -1 for i=1:Threads.nthreads()]
torc_comm = undef
torc_server_thread = undef
torc_deps_lock = SpinLock()
torc_use_server = true



torc_last_qid = -1
torc_executed = 0
torc_created = 0
torc_stats_lock = SpinLock()
torc_steal_lock = SpinLock()

torc_exit_flag = false

_torc_shutdowned = false
_torc_launched = false
_torc_inited = false

# timer
function gettime()
    t = time_ns()*1e-9
    return t
end


# tls
function _torc_tls_get_curr_task()
   tid = threadid()
   println("calling torc_tls_get_curr_task: ", tid)
   ptr = torc_tls_curr_task_array[tid]
   task = unsafe_pointer_to_objref(ptr)
   return task
end

function _torc_tls_set_curr_task(task)
   global torc_tls_curr_task_array
   tid = threadid()
   println("calling torc_tls_set_curr_task: ", tid)
   torc_tls_curr_task_array[tid] = pointer_from_objref(task)
   # println("torc_tls_curr_task_array=", torc_tls_curr_task_array)
end

function _torc_tls_get_id()
   tid = threadid()
   return torc_tls_id_array[tid]
end

function _torc_tls_set_id(id)
   # tid = threadid()
   # torc_tls_id_array[tid] = id
end

function self()
   return torc_tls_get_curr_task()
end


# 
function node_id()
    return MPI.Comm_rank(torc_comm)
end

function num_nodes()
    return MPI.Comm_size(torc_comm)
end

function worker_local_id()
    # Local id of current worker thread
    return _torc_tls_get_id()
end

function num_local_workers()
    # Number of local workers
    return torc_num_workers
end

function worker_id()
    # Global id of current worker thread
    return node_id() * num_local_workers() + _torc_tls_get_id()
end

function num_workers()
    # Total number of workers
    return num_nodes() * num_local_workers()
end



# task
struct TaskT
    desc::Dict{Any}
end

function input(t::TaskT)
    return t.desc["args"]
end

function result(t::TaskT)
    return t.desc["out"]
end


# task management
function _do_work(task)
    global torc_executed

    if num_nodes() > 1
        sleep(TORC_TASK_YIELDTIME)
    end

    _torc_tls_set_curr_task(task)

    # println("executing task=", task)

    f = task["f"]
    a = task["args"]

    #if task["iscb"]
    #    y = f(a)
    #else
    #    y = f(a...)
    #end
    y = f(a...)

    if node_id() == task["homenode"]

        task["out"] = deepcopy(y)  # check

        parent_id = task["parent"]
        parent = unsafe_pointer_to_objref(parent_id)
 
        lock(torc_deps_lock)
        parent["deps"] -= 1
        unlock(torc_deps_lock)

        # trigger the callback function
        cb_task = task["cbtask"]
        if cb_task != nothing
            cb_task["args"] = vcat(TaskT(task))  # vcat to transform to varargs
            if task["async_callback"]
                enqueue(cb_task["level"], cb_task)
            else
                f = cb_task["f"]
                a = cb_task["args"]
                y = f(a...)
                if task["counted"]
                    lock(torc_stats_lock)
                    torc_executed += 1
                    unlock(torc_stats_lock)
                end
            end
        end
    else
        # nothing for the moment
    end

    if task["counted"]
        lock(torc_stats_lock)
        torc_executed += 1
        unlock(torc_stats_lock)
    end
end

function worker(arg)
    tid = threadid()
    println("tid= $(tid) arg= $(arg)")
    task = nothing

    while true
        while true
            task = dequeue()
            if task == nothing
                # try to steal
                break
            else
                if task["mytask"] == "none"
                    break
                end
            end
            _do_work(task)
        end

        if task == nothing
        elseif task["mytask"] == "none"
            break
        end
    end
end

function submit(f, args...; qid=-1, callback=nothing, async_callback=true, counted=true)
    global torc_created

    task = Dict()
    task["mytask"] = pointer_from_objref(task)
    task["f"] = f
    task["cb"] = callback
    task["async_callback"] = async_callback
    task["args"] = deepcopy(args) # firstprivate
    task["out"] = nothing
    task["homenode"] = node_id()
    task["deps"] = 0
    task["counted"] = counted
    task["iscb"] = false

    print("getting parent")
    parent = _torc_tls_get_curr_task()
    print("got parent")
    task_level = parent["level"] + 1
    if task_level >= TORC_QUEUE_LEVELS
        task_level = TORC_QUEUE_LEVELS - 1
    end
    task["level"] = task_level


    cb_task = nothing
    if callback != nothing
        cb_task = Dict()
        cb_task["mytask"] = pointer_from_objref(cb_task)
        cb_task["f"] = callback
        cb_task["args"] = nothing
        cb_task["out"] = nothing
        cb_task["homenode"] = node_id()
        cb_task["deps"] = 0
        cb_task["counted"] = counted
        cb_task["cbtask"] = nothing
        cb_task["level"] = task_level
        cb_task["iscb"] = true
    end

    if qid != nothing
        task["parent"] = pointer_from_objref(parent)
        lock(torc_deps_lock)
        parent["deps"] += 1
        unlock(torc_deps_lock)

        if counted
            lock(torc_stats_lock)
            torc_created += 1
            unlock(torc_stats_lock)
        end

        if callback != nothing
            # println("callback != nothing")
            cb_task["parent"] = pointer_from_objref(parent)

            if counted
                lock(torc_stats_lock)
                torc_created += 1
                unlock(torc_stats_lock)
            end

            if async_callback
                lock(torc_deps_lock)
                parent["deps"] += 1
                unlock(torc_deps_lock)
            end

            task["cbtask"] = cb_task
        else
            task["cbtask"] = nothing
        end
    else
        return
    end


    # push!(torc_q, task)
    taskobj = TaskT(task)
    push!(torc_q[task_level], task)

#    return task
    return taskobj
end

function dequeue()
    task = nothing

    # Extract a task from a queue
    for i=1:TORC_QUEUE_LEVELS
        task = maybepopfirst!(torc_q[i])
        if task == nothing
            continue
        else
            task = something(task)
            return task
        end
    end

    # check also the special queue for termination signal
    task = maybepopfirst!(torc_q[TORC_QUEUE_LEVELS+1])
    if task == nothing
        sleep(TORC_WORKER_YIELDTIME)
    else
        task = something(task)
    end
    return task
end

function enqueue(level, task)
    push!(torc_q[level], task)    
end

function wait()
    global torc_executed
    self = _torc_tls_get_curr_task()
    task = nothing  # not required

    while true
        lock(torc_deps_lock)
        deps = self["deps"]
        unlock(torc_deps_lock)

        if deps == 0
            break
        end

        while true
            task = dequeue()

            if task == nothing
                break
            else
                # task = something(task)
                # print("task[self]=", task)
                _do_work(task)
            end
        end
    end

    _torc_tls_set_curr_task(self)

end

# initialization, launching and finalization
global main_task = Dict()

function init()
    global torc_comm

    MPI.Init()
    torc_comm = MPI.COMM_WORLD
    rank = MPI.Comm_rank(torc_comm)
    nprocs = MPI.Comm_size(torc_comm)
    if nprocs == 1
        global torc_num_workers = Threads.nthreads()
    else
        global torc_num_workers = Threads.nthreads() - 1
    end

    if rank == 0
        _torc_tls_set_id(0)

       main_task["mytask"] = pointer_from_objref(main_task)
       main_task["args"] = 0
       main_task["f"] = 0 
       main_task["out"] = nothing
       main_task["homenode"] = node_id()
       main_task["deps"] = 0
       main_task["parent"] = UInt64(0)
       main_task["level"] = 0
       _torc_tls_set_curr_task(main_task)

    else
        # workers + server thread

    end

    # torc_last_qid=node_id()

    #if torc_num_nodes() == 1
    #    torc_use_server = False
    #end
end


final_task = [Dict() for i=1:torc_num_threads]


function _torc_finalize()
    println("Finalizing")
    # sleep(1)
    for i in 1:torc_num_workers-1
        final_task[i]["mytask"] = "none"
        push!(torc_q[TORC_QUEUE_LEVELS], final_task[i])
    end
end

function finalize()
    println("created=", torc_created)
    println("executed=", torc_executed)
end

function launch(f)
    nthreads = Threads.nthreads()
    @threads :static for i in 0:nthreads-1
        if i == 0
           f()
           _torc_finalize()
        else 
           _torc_tls_set_id(i)
           # sleep(1)
           worker(i)
        # elseif i >= 1 && i < num_workers 
        #   sleep(0.1)
        #   worker(i)
        #else
           # server_thread()
        end
    end

   #@sync begin
   #     Threads.@spawn begin
   #         sleep(1)
   #         worker(1)
   #     end
   #     f()
   # end
end

function start(f)
    init()
    launch(f)
    finalize()
    MPI.Finalize()
end


# map function
function tmap(f, seq...)
    l = length(seq[1])
    # qid = [-1 for _ in 1:l]
    fx = [f for _ in 1:l]

    println("seq=", seq)
    # println("qid=", qid)
    println("fx=", fx)

    # t_all = map(submit, qid, fx, seq...)
    t_all = map(submit, fx, seq...)
    wait()

    res = Vector{Any}()
    for t in t_all
        # push!(res, t["out"])
        push!(res, result(t))
    end
    return res
end

torc_task = submit
torc_waitall = wait
torc_map = tmap

export gettime, node_id, num_nodes
export init, launch, finalize, start
export submit, wait, tmap
export input, result
export torc_task, torc_waitall, torc_map


end # module

