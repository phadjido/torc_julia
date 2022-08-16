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
            task1 = torcpy.torc_task(-1, fib, n_1)
            task2 = torcpy.torc_task(-1, fib, n_2)
            torcpy.torc_waitall()
            result = task1["out"]+task2["out"]
        end
    end
    return result
end


function app_main()
    n = 6
    t0 = torcpy.torc_gettime()
    res = fib(n)
    t1 = torcpy.torc_gettime()
    println("fib(", n, ")=", res)
    println("elapsed time=", t1-t0)
end


function main()
    torcpy.torc_init()
    torcpy.torc_launch(app_main)
    torcpy.torc_finalize()
end


main()
