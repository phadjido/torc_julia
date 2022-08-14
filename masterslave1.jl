
function torc_node_id()
    return 0
end

function torc_task(queue, f, args...)
    res = f(args...)
    out = Dict("inp" => args, "out" => res)
    return out
end

function torc_gettime()
    t = time_ns()*1e-9
    return t
end

function torc_waitall()
end

function torc_init()
end

function torc_finalize()
end

function torc_launch(f)
    f()
end


function slave(inp)
    sleep(1)
    out=sqrt(inp)
    # println(inp, out)
    println("slave inp=", inp, " out=", out, " ...on node ", torc_node_id())
    return out
end


function app_main()
    t_all = []

    t0=torc_gettime()
    ntasks = 4

    sequence = 1:ntasks+1   # range(1,ntasks+1)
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
