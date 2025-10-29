include("./src/torc.jl")
import .torcjulia

function work(x)
    sleep(0.05) 
    y = x^2
    println("work inp=$(x), out=$(y) ... on node $(torcjulia.node_id()) worker $(torcjulia.worker_id()) thread $(Threads.threadid())")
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

# torcjulia.set_logger_level(Logging.Warn)
torcjulia.start(main)