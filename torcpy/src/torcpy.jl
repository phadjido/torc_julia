module torcpy

using ConcurrentCollections
using Base.Threads

function torc_hello()
    print("Hello World...!")
end

# module data
torc_q = ConcurrentQueue{Any}();
torc_num_workers = Threads.nthreads();
torc_tls_curr_task_array = Array{Ptr}(undef, Threads.nthreads())
torc_tls_id_array = [-1 for i = 1:Threads.nthreads()]
torc_deps_lock = SpinLock()

torc_executed = 0
torc_created = 0
torc_stats_lock = SpinLock()

# timer
function torc_gettime()
    t = time_ns()*1e-9
    return t
end


# tls
function torc_tls_get_curr_task()
   tid = threadid()
   ptr = torc_tls_curr_task_array[tid]
   task = unsafe_pointer_to_objref(ptr)
   return task
end

function torc_tls_set_curr_task(task)
   tid = threadid()
   # println("calling torc_tls_self_curr_task", task)
   torc_tls_curr_task_array[tid] = pointer_from_objref(task)
   # println("torc_tls_curr_task_array=", torc_tls_curr_task_array)
end

function torc_tls_get_id()
   tid = threadid()
   return torc_tls_id_array[tid]
end

function torc_tls_set_id(id)
   tid = threadid()
   torc_tls_id_array[tid] = id
end

function torc_self()
   return torc_tls_get_curr_task()
end

function torc_node_id()
    return 0
end

function torc_num_nodes()
    return 1
end


# task management
function do_work(task)
    global torc_executed

    torc_tls_set_curr_task(task)

    f = task["f"]
    a = task["inp"]
    y = f(a...)
    task["out"] = y

    parent_id = task["parent"]
    parent = unsafe_pointer_to_objref(parent_id)
    lock(torc_deps_lock)
    parent["deps"] -= 1
    unlock(torc_deps_lock)

    lock(torc_stats_lock)
    torc_executed += 1
    unlock(torc_stats_lock)
end

function worker(arg)
    tid = threadid()
    println("tid= $(tid) arg= $(arg)")
    task = nothing

    while true
        while true
            task = maybepopfirst!(torc_q)
            if task == nothing
                # println(tid, " ... queue is empty")
                sleep(0.1)
                break
            else
                task = something(task)
                if task["self"] == "none"
                    break
                end
            end
            do_work(task)
        end

        if task == nothing
        elseif task["self"] == "none"
            break
        end
    end
end

function torc_task(qid, f, args...)
    global torc_created
    task = Dict()
    task["inp"] = deepcopy(args) # firstprivate
    task["f"] = f
    task["out"] = 0
    task["self"] = pointer_from_objref(task)
    task["homenode"] = torc_node_id()
    task["deps"] = 0

    parent = torc_tls_get_curr_task()
    task["parent"] = pointer_from_objref(parent)
    lock(torc_deps_lock)
    parent["deps"] += 1
    unlock(torc_deps_lock)

    lock(torc_stats_lock)
    torc_created += 1
    unlock(torc_stats_lock)

    push!(torc_q, task)
    return task
end

function torc_waitall()
    global torc_executed
    self = torc_tls_get_curr_task()
    task = nothing  # not required

    while true
        lock(torc_deps_lock)
        deps = self["deps"]
        unlock(torc_deps_lock)

        if deps == 0
            break
        end

        while true
            task = maybepopfirst!(torc_q)
            if task == nothing
                sleep(0.1)
                break

                #if TORC_STEALING_ENABLED:
                #    task = torc_steal()
                #    if task["type"] == "nowork":
                #        time.sleep(0.01)
                #        break
                #    else:
                #        pass
                #else:
                #    break
            else
                task = something(task)
                # print("task[self]=", task)
                do_work(task)
            end

        end
    end

    torc_tls_set_curr_task(self)

end

# initialization, launching and finalization
main_task = Dict()

function torc_init()
    torc_tls_set_id(0)

    main_task["inp"] = 0
    main_task["f"] = 0 
    main_task["out"] = 0
    main_task["homenode"] = torc_node_id()
    main_task["deps"] = 0
    main_task["self"] = pointer_from_objref(main_task)
    main_task["parent"] = UInt64(0)
    torc_tls_set_curr_task(main_task)

    # torc_last_qid=torc_node_id()

    #if torc_num_nodes() == 1:
    #    torc_use_server = False
end


final_task = [Dict() for i=1:torc_num_workers]

function _torc_finalize()
    println("Finalizing")
    # sleep(1)
    for i in 1:torc_num_workers-1
        final_task[i]["self"] = "none"
        push!(torc_q, final_task[i])
    end
end

function torc_finalize()
    println("created=", torc_created)
    println("executed=", torc_executed)
end

function torc_launch(f)
    nthreads = Threads.nthreads()
    @threads for i in 0:nthreads-1
        if i == 0
           f()
           _torc_finalize()
        else
           sleep(0.1)
           worker(i)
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


function torc_map(f, seq...)
    l = length(seq[1])
    qid = [-1 for _ in 1:l]
    fx = [f for _ in 1:l]

    println("seq=", seq)
    println("qid=", qid)
    println("fx=", fx)

    t_all = map(torc_task, qid, fx, seq...)
    torc_waitall()


    res = Vector{Any}()
    for t in t_all
        push!(res, t["out"])
    end
    return res
end

export torc_gettime, torc_node_id, torc_task, torc_waitall, torc_init, torc_finalize, torc_launch, torc_map


end # module


