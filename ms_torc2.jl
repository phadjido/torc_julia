#push!(LOAD_PATH, pwd())
#import torcpy

include("torcpy/src/torcpy.jl")

function slave(inp)
    sleep(1)
    out=sqrt(inp[1])
    println("slave inp=", inp, " out=", out, " ...on node ", torcpy.torc_node_id())
    # println("torc_self=", torcpy.torc_self())
    return out
end


function app_main()
    t_all = []

    t0=torcpy.torc_gettime()
    ntasks = 4

    ii = [1, 2, 3, 4]
    sequence = 1:ntasks
    println("sequence=", sequence)
    for i in sequence
        task = torcpy.torc_task(-1, slave, ii)
        ii[1] += 1
        push!(t_all, task)
    end

    torcpy.torc_waitall()
    t1=torcpy.torc_gettime()

    for task in t_all
        println("Received: f(", task["inp"], ")=", task["out"])
    end

    println("Elapsed time=", t1-t0, " s")
end


function main()
    torcpy.torc_init()
    torcpy.torc_launch(app_main)
    torcpy.torc_finalize()
end


main()
