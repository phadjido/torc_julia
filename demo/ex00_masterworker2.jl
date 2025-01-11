#push!(LOAD_PATH, ".." * pwd())
#import torc
using Formatting

include("../torc/src/torc.jl")


# printx(x,N) = sprintf1("%10.$(N)f", x)
printx(x,N) = sprintf1("%.$(N)f", x)

function slave(inp)
    sleep(1)
    out=sqrt(inp[1])
    println("slave inp=", inp, " out=", printx(out,4), " ...on node:", torc.node_id(), " and worker:", torc.worker_id())
    # printx(out, 4)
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
        println("Received: f(", torc.input(t), ")=", printx(torc.result(t), 4))
    end

    println("Elapsed time=", printx(t1-t0,4), " s")
end


function main()
    torc.start(app_main)
end


main()
