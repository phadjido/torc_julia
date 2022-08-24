#push!(LOAD_PATH, ".." * pwd())
#import torc

include("../torc/src/torc.jl")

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
            task1 = torc.submit(qid=-1, fib, n_1)
            task2 = torc.submit(qid=-1, fib, n_2)
            torc.torc_waitall()
            # result = task1["out"]+task2["out"]
            result = torc.result(task1)+torc.result(task2)
        end
    end
    return result
end

function app_main()
    n = 6
    t0 = torc.gettime()
    res = fib(n)
    t1 = torc.gettime()
    println("fib(", n, ")=", res)
    println("elapsed time=", t1-t0)
end


function main()
    torc.start(app_main)
end


main()
