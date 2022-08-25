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

    t0=torc.gettime()
    ntasks = 4
    sequence = 1:ntasks
    ii = [1, 2, 3, 4]
    println("sequence=", sequence)

    tasks = []

    for i in sequence
        t = torc.submit(qid=-1, slave, ii)
        ii[1] += 1
        push!(tasks, t)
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
