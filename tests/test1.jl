include("../torc/src/torc.jl")
import .torc as torcjulia

function work(x)
    sleep(0.02) 
    y = x^2
    println("work inp=$(x), out=$(y) ... on node $(torc.node_id()) worker $(torc.worker_id()) thread $(Threads.threadid())")
    return y
end

function main()
    ntasks = 128
    sequence = 1:ntasks

    for i in sequence
        torcjulia.submit(work, i)
    end

    tasks = torcjulia.torc_wait(; return_completed = true)

    for t in tasks
        println("Res: $(torcjulia.input(t))^2 = $(torcjulia.result(t))")
    end

end

torcjulia.start(main)