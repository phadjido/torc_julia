#push!(LOAD_PATH, pwd())
#import torcpy

include("torcpy/src/torcpy.jl")

function slave(inp)
    sleep(1)
    out=sqrt(inp)
    println("slave inp=", inp, " out=", out, " ...on node ", torcpy.node_id())
    return out
end

function app_main()
    ntasks = 4
    sequence = [i for i in 1:ntasks]

    t0=torcpy.gettime()
    res = torcpy.tmap(slave, sequence)
    t1=torcpy.gettime()

    i=1
    for r in res
        println("Received: f(", sequence[i], ")=", r)
        i=i+1
    end

    println("Elapsed time=", t1-t0, " s")
end

function main()
    torcpy.start(app_main)
end


main()
