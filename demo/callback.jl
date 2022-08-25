#push!(LOAD_PATH, ".." * pwd())
#import torc

include("../torc/src/torc.jl")

function cb(task)
    # println("hello from callback")
    println("Callback: f(", torc.input(task), ")=", torc.result(task))
end

function work(x)
    sleep(1)
    y=x*x
    println("work inp=", x, " out=", y, " ...on node ", torc.node_id())
    return y
end


function app_main()
    t_all = []

    t0=torc.gettime()
    ntasks = 4

    sequence = 1:ntasks
    println("sequence=", sequence)
    for i in sequence
        task = torc.submit(work, i, callback=cb, async_callback=false)
        push!(t_all, task)
    end

    torc.waitall()
    t1=torc.gettime()

    for task in t_all
        println("Received: f(", torc.input(task), ")=", torc.result(task))
    end

    println("Elapsed time=", t1-t0, " s")
end


function main()
    torc.start(app_main)
end


main()
