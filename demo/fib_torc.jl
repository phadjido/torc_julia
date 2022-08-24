#push!(LOAD_PATH, pwd())
#import torcpy

include("torcpy/src/torcpy.jl")

function fib(n)
    sleep(1)
    if n == 0
        result = 0
    elseif n == 1
        result = 1
    else
        n_1=n-1
        n_2=n-2
        if n < 1
            result1=fib(n_1)
            result2=fib(n_2)
            result=result1+result2
        else
            task1 = torcpy.submit(-1, fib, n_1)
            task2 = torcpy.submit(-1, fib, n_2)
            torcpy.torc_waitall()
            # result = task1["out"]+task2["out"]
            result = torcpy.result(task1)+torcpy.result(task2)
        end
    end
    return result
end

function app_main()
    n = 6
    t0 = torcpy.gettime()
    res = fib(n)
    t1 = torcpy.gettime()
    println("fib(", n, ")=", res)
    println("elapsed time=", t1-t0)
end


function main()
    torcpy.start(app_main)
end


main()
