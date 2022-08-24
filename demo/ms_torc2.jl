#push!(LOAD_PATH, ".." * pwd())
#import torc

include("../torc/src/torc.jl")

function slave(inp)
    sleep(1)
    out=sqrt(inp[1])
    println("slave inp=", inp, " out=", out, " ...on node ", torc.node_id())
    return out
end


function app_main()
    t_all = []

    t0=torc.gettime()
    ntasks = 4

    ii = [1, 2, 3, 4]
    sequence = 1:ntasks
    println("sequence=", sequence)
    for i in sequence
        task = torc.submit(qid=-1, slave, ii)
        ii[1] += 1
        push!(t_all, task)
    end

    torc.waitall()
    t1=torc.gettime()

    for task in t_all
        # println("Received: f(", task["inp"], ")=", task["out"])
        println("Received: f(", torc.input(task), ")=", torc.result(task))
    end

    println("Elapsed time=", t1-t0, " s")
end


function main()
    torc.start(app_main)
end


main()
