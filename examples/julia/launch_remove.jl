include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function work(x)
    sleep(0.01); y = x^3

    println("work inp = $(round(x, digits = 3)), out = $(round(y, digits = 3)) \
             on node $(torcjulia.node_id()) worker $(torcjulia.worker_id())")
    y
end

function main()
    ntasks = 10; inputs = 1:ntasks
    init_procs = torcjulia.num_nodes()

    t0 = time_ns() * 1e-9

    tasks = [torcjulia.submit(work, x) for x in inputs]
    torcjulia.wait(tasks)

    elapsed = time_ns() * 1e-9 - t0

    for (i, task) in enumerate(tasks)
        x = inputs[i]; y = torcjulia.result(task)
        println("res: $x^2 = $y")
    end

    println("total time: $elapsed")

    num_child_procs = rand(2:5); weights = [1, 1, 2]

    # torcjulia.set_scheduling_policy(:WRR,  weights)

    # torcjulia.launch_mpi_workers(; num_procs = num_child_procs, weights = [9, 4])
    torcjulia.launch_mpi_workers(; num_procs = num_child_procs)
    
    t0 = time_ns() * 1e-9

    tasks = [torcjulia.submit(work, x) for x in inputs]
    torcjulia.wait(tasks)

    elapsed = time_ns() * 1e-9 - t0

    for (i, task) in enumerate(tasks)
        x = inputs[i]; y = torcjulia.result(task)
        println("res: $x^2 = $y")
    end

    println("total time (after insertion): $elapsed")

    rem_node_id = rand(init_procs:torcjulia.num_nodes()-1) 
    println("removing mpi worker with rank $rem_node_id")

    torcjulia.remove_mpi_worker(; node_id = rem_node_id) # remove the mpi worker with rank -> rem_node_id

    
    t0 = time_ns() * 1e-9

    tasks = [torcjulia.submit(work, x) for x in inputs]
    torcjulia.wait(tasks)

    elapsed = time_ns() * 1e-9 - t0

    for (i, task) in enumerate(tasks)
        x = inputs[i]; y = torcjulia.result(task)
        println("res: $x^2 = $y")
    end

    rem_node_id = rand(init_procs:torcjulia.num_nodes()-1) 
    println("removing mpi worker with rank $rem_node_id")

    torcjulia.remove_mpi_worker(; node_id = rem_node_id) # remove the mpi worker with rank -> rem_node_id
    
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