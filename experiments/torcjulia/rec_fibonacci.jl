# parallel recursive computation of fibonacci nums using torcjulia

include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

const FIBONACCI_NUMS = 45
const THRES = 30

function fib(n::Int)
    if n == 0
        return 0
    elseif n == 1
        return 1
    elseif n < THRES
        return fib(n - 1) + fib(n - 2)
    else
        task1 = torcjulia.submit(fib, n - 1)
        task2 = torcjulia.submit(fib, n - 2)
        torcjulia.torc_wait()
        return torcjulia.result(task1) + torcjulia.result(task2)
    end
end

function main()
    start_time = time_ns() * 1e-9
    result = fib(FIBONACCI_NUMS)
    end_time = time_ns() * 1e-9

    println("fib($FIBONACCI_NUMS) -> $result")
    println("total time: $(round(end_time - start_time, digits = 5)) secs")
end

torcjulia.start(main)