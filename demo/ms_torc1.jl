#push!(LOAD_PATH, pwd())
#import torcpy

include("torcpy/src/torcpy.jl")

function slave(inp)
    sleep(1)
    out=sqrt(inp)
    println("slave inp=", inp, " out=", out, " ...on node ", torcpy.node_id())
    # println("self=", torcpy.self())
    return out
end


function app_main()
    t_all = []

    t0=torcpy.gettime()
    ntasks = 4

    sequence = 1:ntasks
    println("sequence=", sequence)
    for i in sequence
        task = torcpy.submit(-1, slave, i)
        push!(t_all, task)
    end

    torcpy.waitall()
    t1=torcpy.gettime()

    for task in t_all
        # println(task)
        # println("Received: f(", task["inp"], ")=", task["out"])
        println("Received: f(", torcpy.input(task), ")=", torcpy.result(task))
    end

    println("Elapsed time=", t1-t0, " s")
end


function main()
    torcpy.start(app_main)
    # torcpy.init()
    # torcpy.launch(app_main)
    # torcpy.finalize()
end


main()
