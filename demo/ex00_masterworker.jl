#push!(LOAD_PATH, ".." * pwd())
#import torc

include("../torc/src/torc.jl")

function work(x)
    sleep(10)
    y=sqrt(x)
    println("work inp=", x, " out=", y, " ...on node ", torc.node_id())
    return y
end

##f = x -> x^2

function app_main()
    ntasks = 4
    sequence = 1:ntasks

    println("app_main...")
    t0=torc.gettime()
    tasks = []

    # f = x -> x^2

    num_nodes = torc.num_nodes()
    for i in sequence
        task = torc.submit(work, i, qid=i%num_nodes)
        push!(tasks, task)
    end
    torc.wait()
    t1=torc.gettime()

    for t in tasks
        println("Received: f(", torc.input(t), ")=", torc.result(t))
    end

    println("Elapsed time=", t1-t0, " s")
end


function main()
    torc.start(app_main)
end


main()
