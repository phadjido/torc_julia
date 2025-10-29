include("../torc/src/torc.jl")
import .torc as torcjulia

function work(x)
    sleep(0.2) 
    y = x^2
    println("work inp=$(x), out=$(y) ... on node $(torc.node_id()) worker $(torc.worker_id()) thread $(Threads.threadid())")
    return y
end

function main()
    ntasks = 512
    sequence = 1:ntasks

    time1 = time_ns() * 10^-9

    for i in sequence
        torcjulia.submit(work, i)
    end

    tasks = torcjulia.torc_wait(; return_completed = true)

    # for t in tasks
    #     println("Res: $(torcjulia.input(t))^2 = $(torcjulia.result(t))")
    # end

   
    println("Total time: $(time_ns() * 10^-9 - time1)")
  

end

torcjulia.start(main)