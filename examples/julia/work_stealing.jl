include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

using Random

function work(x)
    torcjulia.node_id() % 2 == 0 ? sleep(0.1) : nothing
    y = x * x
    println("taskfun inp = $x, out = $y ...on node $(torcjulia.node_id())")
    y
end

function main()

    nodes = torcjulia.num_nodes()
    if nodes < 2
        println("[Rank: $(torcjulia.node_id())] this example needs at least two Julia processes. exiting...")
        exit()
    end

    local_workers = torcjulia.num_local_workers()
    if local_workers > 1
        println("[Rank: $(torcjulia.node_id())] this example should use one worker thread per MPI process. exiting...")
        exit()
    end

    ntasks = 20
    torcjulia.enable_stealing()

    start_time = time()
    tasks = []
    for i in 1:ntasks
        push!(tasks, torcjulia.submit(work, i))
    end

    torcjulia.torc_wait()
    end_time = time()
    torcjulia.disable_stealing()

    for task in tasks
        println("Received: $(torcjulia.input(task))^2=$(torcjulia.result(task))")
    end

    println("Elapsed time = $(round(end_time - start_time, digits = 5)) seconds")

    start_time = time()
    tasks = []
    for i in 1:ntasks
        push!(tasks, torcjulia.submit(work, i, qid = 1))
    end

    torcjulia.torc_wait()
    end_time = time()

    for task in tasks
        println("Received: $(torcjulia.input(task))^2=$(torcjulia.result(task))")
    end

    println("Elapsed time = $(round(end_time - start_time, digits = 5)) seconds")
end

torcjulia.start(main)