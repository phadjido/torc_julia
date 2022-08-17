#push!(LOAD_PATH, pwd())
#import torcpy

include("torcpy/src/torcpy.jl")

function slave(inp)
    sleep(1)
    out=sqrt(inp)
    println("slave inp=", inp, " out=", out, " ...on node ", torcpy.torc_node_id())
    # println("torc_self=", torcpy.torc_self())
    return out
end

function app_main()
    ntasks = 4
    sequence = [i for i in 1:ntasks]

    t0=torcpy.torc_gettime()
    res = torcpy.torc_map(slave, sequence)
    t1=torcpy.torc_gettime()

    i=1
    for r in res
        println("Received: f(", sequence[i], ")=", r)
        i=i+1
    end

    println("Elapsed time=", t1-t0, " s")
end

function main()
    torcpy.torc_init()
    torcpy.torc_launch(app_main)
    torcpy.torc_finalize()
end


main()
