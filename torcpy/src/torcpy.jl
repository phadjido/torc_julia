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

torc_q = ConcurrentQueue{Any}();
torc_tls_curr_task = [0 for i = 1:Threads.nthreads()]
torc_tls_id = [-1 for i = 1:Threads.nthreads()]

function torc_node_id()
    return 0
end

function torc_task(queue, f, args...)
    task = Dict("inp" => args, "f" => f, "out" => 0)
    # task["id"] = pointer_from_objref(task)
    # task["homenode"] = 0
    push!(torc_q, task)
    return task
end

function execute_task(task)
    f = task["f"]
    args = task["inp"]
    y = f(args...)
    task["out"] = y
end

function worker_loop(arg)
    tid = threadid()
    println("tid= $(tid) arg= $(arg)")

    while true
        task = maybepopfirst!(torc_q)
        # println(task)
        if task == nothing
            println("task is nothing")
            break
        else
            task = something(task)
            # println(pointer_from_objref(y))
            t0 = time_ns()*1e-9
            println(tid, " ", task["inp"])
            execute_task(task)
            t1 = time_ns()*1e-9
            println(t1-t0)
        end
    end
end

function torc_waitall()
    worker_loop(0)
end

function torc_init()
end

function torc_finalize()
end

function torc_launch(f)
    # f()

    nthreads = Threads.nthreads()
    
    @threads for i in 0:nthreads-1
        if i == 0
           f()
        else
           sleep(1)
           worker_loop(i)
        end
    end

   #@sync begin
   #     Threads.@spawn begin
   #         sleep(1)
   #         worker_loop(1)
   #     end
   #     f()
   # end
end

end # module
