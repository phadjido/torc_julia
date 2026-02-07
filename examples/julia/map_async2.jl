include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function work(x)
    sleep(0.3)
    x^2
end

function master_work()
   println("Main thread of master MPI process is doing some work here while tasks are being processed.")
end

function main()
    n_tasks = 10; data = 1:n_tasks
    results = torcjulia.map_async(work, data; callback = r -> println("Total sum: $(sum(r))"))

    println("Main thread of the master MPI process has submitted all tasks and now proceeds to call master_work()," *
            "while the worker threads work on completing the submitted tasks.")
    
    master_work(); println("Main thread of master MPI process finished its work and now waits for the completion of spawned tasks.")
    results = torcjulia.get(results)
    
    for (i, res) in enumerate(results)
        println("$(data[i]) -> $res")
    end
end

torcjulia.start(main)  