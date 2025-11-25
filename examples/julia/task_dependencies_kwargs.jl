include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function task_1()
    sleep(2)
    println("[Task 1] Finished computation, returning 10")
    return 10
end

function task_2(res)
    val = torcjulia.result(res)
    println("[Task 2] Received Task 1 result: $val, doubling it...")
    sleep(1)
    return val * 2
end

function task_3()
    sleep(1.5)
    println("[Task 3] Independent task finished, returning 5")
    return 5
end

function subtask_a(; fut)
    val = torcjulia.result(fut)
    sleep(1)
    println("[Subtask A] Processing value $val, returning $(val + 1)")
    return val + 1
end

function subtask_b(; fut)
    val = torcjulia.result(fut)
    sleep(0.5)
    println("[Subtask B] Processing value $val, returning $(val * 3)")
    return val * 3
end

function subtask_c(; futures::Tuple)
    r1 = torcjulia.result(futures[1])
    r2 = torcjulia.result(futures[2])
    sleep(1)
    println("[Subtask C] Combining $r1 and $r2, returning $(r1 + r2)")
    return r1 + r2
end

function main()
    torcjulia.enable_stealing()
    println("[Main] Submitting tasks using tuples...")

    fut1 = torcjulia.submit(task_1)
    fut2 = torcjulia.submit(task_2, fut1)
    fut3 = torcjulia.submit(task_3)

    fut_a = torcjulia.submit(subtask_a; fut = fut2)
    fut_b = torcjulia.submit(subtask_b; fut = fut3)

    fut_c = torcjulia.submit(subtask_c; futures = (fut_a, fut_b))

    torcjulia.torc_wait()

    result_c = torcjulia.result(fut_c)
    println("[Main] Result of subtask_c: $result_c")
end

torcjulia.start(main)