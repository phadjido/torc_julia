#push!(LOAD_PATH, pwd())
#import torcpy

include("torcpy/src/torcpy.jl")

function slave(inp)
    sleep(1)
    out=sqrt(inp[1])
    println("slave inp=", inp, " out=", out, " ...on node ", torcpy.node_id())
    return out
end


function app_main()
    t_all = []

    t0=torcpy.gettime()
    ntasks = 4

    ii = [1, 2, 3, 4]
    sequence = 1:ntasks
    println("sequence=", sequence)
    for i in sequence
        task = torcpy.submit(-1, slave, ii)
        ii[1] += 1
        push!(t_all, task)
    end

    torcpy.waitall()
    t1=torcpy.gettime()

    for task in t_all
        # println("Received: f(", task["inp"], ")=", task["out"])
        println("Received: f(", torcpy.input(task), ")=", torcpy.result(task))
    end

    println("Elapsed time=", t1-t0, " s")
end


function main()
    torcpy.start(app_main)
end


main()
