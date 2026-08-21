include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function work(x)
    sleep(0.1)
    y = x^2

    println("work inp = $(round(x, digits = 3)), out = $(round(y, digits = 3)) \
             on node $(torcjulia.node_id()) worker $(torcjulia.worker_id())")
    y
end

function main()
    ntasks = 20; inputs = 1:ntasks

    t0 = time_ns() * 1e-9

    tasks = [torcjulia.submit(work, x) for x in inputs]
    torcjulia.wait(tasks)

    elapsed = time_ns() * 1e-9 - t0

    for (i, task) in enumerate(tasks)
        x = inputs[i]; y = torcjulia.result(task)
        println("res: $x^2 = $y")
    end

    println("total time: $elapsed")

    num_child_procs = 2
    weights = [1, 1, 2, 3]

    torcjulia.set_scheduling_policy(:WRR,  weights)

    @time torcjulia.launch_mpi_workers(; num_procs = num_child_procs, weights = [9, 4])
    
    t0 = time_ns() * 1e-9

    tasks = [torcjulia.submit(work, x) for x in inputs]
    torcjulia.wait(tasks)

    elapsed = time_ns() * 1e-9 - t0

    for (i, task) in enumerate(tasks)
        x = inputs[i]; y = torcjulia.result(task)
        println("res: $x^2 = $y")
    end

end

torcjulia.start(main)