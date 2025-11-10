include("../torc/src/torc.jl")
import .torcjulia

function fib(n::UInt64)
    
    if n == 0
        result = 0
    elseif n == 1
        result = 1
    else
        n_1 = n - 1
        n_2 = n - 2
        if n < 30
            result1 = fib(n_1)
            result2 = fib(n_2)
            result = result1 + result2
        else
            task1 = torcjulia.submit(fib, n_1)
            task2 = torcjulia.submit(fib, n_2)
            torcjulia.torc_wait(; return_completed = false)  
            result = torcjulia.result(task1) + torcjulia.result(task2)
        end
    end
    
    result
end

function main() 
    # torcjulia.enable_stealing()
    n = UInt64(45)
    start_time = time_ns() * 1e-9
    result = fib(n)
    end_time = time_ns() * 1e-9
    println("Result {fib($n)}: $result")
    println("Total time {fib($n)}: $(round(end_time - start_time, digits = 5)) seconds")
end

# torcjulia.set_logger_level(Logging.Warn)
torcjulia.start(main)
