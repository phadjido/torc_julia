# parallel recursive computation of fibonacci nums using Distributed

using Distributed

n_workers = parse(Int, get(ENV, "NUM_WORKERS", "4"))
addprocs(n_workers)

@everywhere const FIBONACCI_NUMS = 45
@everywhere const THRES = 30

@everywhere function fib(n::Int)
    if n == 0
        return 0
    elseif n == 1
        return 1
    elseif n < THRES
        return fib(n - 1) + fib(n - 2)
    else
        f1 = @spawnat :any fib(n - 1)
        f2 = @spawnat :any fib(n - 2)
        return fetch(f1) + fetch(f2)
    end
end

function main()
    t0 = time()
    result = fib(FIBONACCI_NUMS)
    t1 = time()
    println("fib($FIBONACCI_NUMS) -> $result")
    println("total time: $(round(t1 - t0, digits=5)) secs")
end

main()