# Demo: testing (same level) task dependencies in torcjulia
# Tasks that take the result of another task as argument suspend until the dependency completes

include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function task_1()
    sleep(2)
    println("[Task 1] Finished computation, returning 10")
    return 10
end

function task_2(res)
    res_val = torcjulia.result(res)
    println("[Task 2] Received Task 1 result: $res_val, doubling it...")
    sleep(1)
    println("[Task 2] Finished processing, returning $(res_val * 2)")
    return res_val * 2
end

function task_3()
    sleep(1.5)
    println("[Task 3] Independent task finished, returning 5")
    return 5
end

function subtask_a(val)
    sleep(1)
    println("[Subtask A] Processing value $val, returning $(val + 1)")
    return val + 1
end

function subtask_b(val)
    sleep(0.5)
    println("[Subtask B] Processing value $val, returning $(val * 3)")
    return val * 3
end

function subtask_c(fut1, fut2)
    r1 = torcjulia.result(fut1); r2 = torcjulia.result(fut2)
    sleep(1)
    println("[Subtask C] Combining $r1 and $r2, returning $(r1 + r2)")
    return r1 + r2
end

function subtask_d(fut)
    res = torcjulia.result(fut)
    sleep(0.7)
    println("[Subtask D] Final processing of $res, returning $(res^2)")
    return res^2
end

function task_4(res2, res3)
    r2 = torcjulia.result(res2)
    r3 = torcjulia.result(res3)
    println("[Task 4] Received results: Task 2 -> $r2, Task 3 -> $r3")
    println("[Task 4] Creating 4 new subtasks...")

    fut_a = torcjulia.submit(subtask_a, r2)
    fut_b = torcjulia.submit(subtask_b, r3)
    fut_c = torcjulia.submit(subtask_c, fut_a, fut_b)
    fut_d = torcjulia.submit(subtask_d, fut_c)

    torcjulia.torc_wait()

    final_result = torcjulia.result(fut_d)
    println("[Task 4] Final result of subtasks chain: $final_result")
end

function main()
    torcjulia.enable_stealing()
    println("[Main] Submitting tasks...")
    fut_1 = torcjulia.submit(task_1)
    fut_2 = torcjulia.submit(task_2, fut_1)
    fut_3 = torcjulia.submit(task_3)
    _ = torcjulia.submit(task_4, fut_2, fut_3)

    torcjulia.torc_wait()
end

torcjulia.start(main)