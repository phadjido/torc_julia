include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function cb(task_res)
    local_thread_id = torcjulia.worker_local_id()
    println("thread $local_thread_id on node $(torcjulia.node_id()): callback called with arg $task_res")
end

function work(x)
    y = x^2; local_thread_id = torcjulia.worker_local_id()
    println("thread $local_thread_id on node $(torcjulia.node_id()): work inp = $x, out = $y")
    y
end

function main()
    n_tasks = 4; data = 1:n_tasks

    futures = [torcjulia.submit(work, x; callback = cb, async_callback = false) for x in data]
    torcjulia.wait(futures)

    for fut in futures
        res = torcjulia.result(fut)
        println("Received: $(torcjulia.input(fut))^2 = $res")
    end
end

torcjulia.start(main)  