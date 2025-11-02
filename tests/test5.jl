include("../torc/src/torc.jl")
import .torcjulia

function g(x, y; bias = 0)
    s = 0.0
    for i in 1:10_000       
        s += sin(x * i) * cos(y * i)
    end
    s + bias
end

function add_(x, y; bias = 0)
    x + y + bias
end

a = 1:10_000; b = 9999:-1:0
extra = 2
bias = 0

function main()
    t0 = time_ns() * 1e-9
    # _ = torcjulia.map(g, a; chunksize = 1, args = (extra,), bias = bias)
    results = torcjulia.map(add_, a, b; chunksize = 100, bias = bias)
    println("Total time: $(time_ns() * 1e-9 - t0)")
    println("first 10 res elems: ", results[1:10])
end

torcjulia.start(main)
