#push!(LOAD_PATH, ".." * pwd())
#import torc

using Base.Threads
include("../torc/src/torc.jl")

function slave(inp)
    sleep(1)
    out=sqrt(inp)
    println("slave inp=", inp, " out=", out, " ...on node ", torc.node_id(), " tid =", threadid())
    return out
end

function app_main()
    ntasks = 4
    sequence = [i for i in 1:ntasks]

    t0=torc.gettime()
    res = torc.tmap(slave, sequence)
    t1=torc.gettime()

    i=1
    for r in res
        println("Received: f(", sequence[i], ")=", r)
        i=i+1
    end

    println("Elapsed time=", t1-t0, " s")
end

function main()
    torc.start(app_main)
end


main()
