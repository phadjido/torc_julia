using ConcurrentCollections
using Base.Threads


torc_queue = ConcurrentQueue{Any}();


function torc_node_id()
    return 0
end

function torc_task(queue, f, args...)
    task = Dict("inp" => args, "f" => f, "out" => 0)
    # task["id"] = pointer_from_objref(task)
    # task["homenode"] = 0
    push!(torc_queue, task)
    return task
end

function torc_gettime()
    t = time_ns()*1e-9
    return t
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
        task = maybepopfirst!(torc_queue)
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


function slave(inp)
    sleep(1)
    out=sqrt(inp)
    println("slave inp=", inp, " out=", out, " ...on node ", torc_node_id())
    return out
end


function app_main()
    t_all = []

    t0=torc_gettime()
    ntasks = 4

    sequence = 1:ntasks+1
    println("sequence=", sequence)
    for i in sequence
        task = torc_task(-1, slave, i)
        push!(t_all, task)
    end

    torc_waitall()
    t1=torc_gettime()

    for task in t_all
        println("Received: f(", task["inp"], ")=", task["out"])
    end

    println("Elapsed time=", t1-t0, " s")
end


function main()
    torc_init()
    torc_launch(app_main)
    torc_finalize()
end


main()
