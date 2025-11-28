using Distributed

addprocs(parse(Int, get(ENV, "NUM_WORKERS", "4")))

@everywhere using Dagger
@everywhere const THRES = 30

@everywhere function fib(n::Int)
    if n <= 1
        return n
    elseif n < THRES
        return fib(n - 1) + fib(n - 2)
    else
        f1 = Dagger.spawn(fib, n - 1)
        f2 = Dagger.spawn(fib, n - 2)
        return fetch(f1) + fetch(f2)
    end
end

function main()
    t0 = time()
    result = fetch(Dagger.spawn(fib, 45))
    t1 = time()
    println("fib(42) -> $result")
    println("total time: $(round(t1 - t0, digits = 5)) secs")
end

main()