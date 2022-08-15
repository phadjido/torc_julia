module torcpy

using ConcurrentCollections
using Base.Threads

export torc_gettime
export torc_hello
export torc_node_id
export torc_task
export torc_waitall
export torc_init
export torc_finalize
export torc_launch 

function torc_hello()
    print("Hello World...!")
end

function torc_gettime()
    t = time_ns()*1e-9
    return t
end

#function unsafe_pointer_from_objref(@nospecialize(x))
#    #= Warning Danger=#
#    ccall(:jl_value_ptr, Ptr{Cvoid}, (Any,), x)
#end

torc_q = ConcurrentQueue{Any}();
torc_num_workers = Threads.nthreads();
torc_tls_curr_task_array = Array{Ptr}(undef, Threads.nthreads())
torc_tls_id_array = [-1 for i = 1:Threads.nthreads()]
torc_deps_lock = SpinLock()

torc_executed = 0
torc_created = 0
torc_stats_lock = SpinLock()

function torc_tls_get_curr_task()
   tid = threadid()
   ptr = torc_tls_curr_task_array[tid]
   task = unsafe_pointer_to_objref(ptr)
   return task
end

function torc_tls_set_curr_task(task)
   tid = threadid()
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

function torc_task(qid, f, args...)
    task = Dict("inp" => args, "f" => f, "out" => 0)
    task["self"] = pointer_from_objref(task)
    task["homenode"] = torc_node_id()
    task["deps"] = 0

    parent = torc_tls_get_curr_task()
    # println("XXX parent=", parent)
    # task["parent"] = UInt64(parent)
    task["parent"] = pointer_from_objref(parent)
    lock(torc_deps_lock)
    parent["deps"] += 1
    unlock(torc_deps_lock)

    lock(torc_stats_lock)
    global torc_created += 1
    unlock(torc_stats_lock)

    push!(torc_q, task)
    return task
end

function do_work(task)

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
    # println(parent)

    lock(torc_stats_lock)
    global torc_executed += 1
    unlock(torc_stats_lock)

end

function worker(arg)
    tid = threadid()
    println("tid= $(tid) arg= $(arg)")

    # TODO: double loop here
    while true
        task = maybepopfirst!(torc_q)
        # println(task)
        if task == nothing
            # println(tid, " ... queue is empty")
            sleep(0.1)
            # temp hack
            if tid == 1
                break
            end
        else
            task = something(task)
            if task["self"] == "none"
                break
            end

            # println(pointer_from_objref(y))
            t0 = time_ns()*1e-9
            println(tid, " ", task["inp"])
            do_work(task)
            t1 = time_ns()*1e-9
            println(t1-t0)
        end
    end
end

function torc_waitall()
    worker(0)
end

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
    # println("main_task=", main_task)
    torc_tls_set_curr_task(main_task)

    # torc_last_qid=torc_node_id()

    #if torc_num_nodes() == 1:
    #    torc_use_server = False
end

function _torc_finalize()
    println("Finalizing")
    sleep(1)
    for i in 1:torc_num_workers-1
        task = Dict("self" => "none")
        push!(torc_q, task)
    end
end

function torc_finalize()
    println("created=", torc_created)
    println("executed=", torc_executed)
end

function torc_launch(f)
    # f()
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

end # module
