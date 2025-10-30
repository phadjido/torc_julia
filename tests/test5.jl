include("../torc/src/torc.jl")
import .torcjulia

function g(x, y; bias = 0)
    s = 0.0
    for i in 1:10_000       
        s += sin(x * i) * cos(y * i)
    end
    return s + bias
end

a = 1:10_000
extra = 2
bias = 1

function main()
    t0 = time_ns() * 1e-9
    _ = torcjulia.map(g, a; chunksize = 1, args = (extra,), bias = bias)
    println("Total time: $(time_ns() * 1e-9 - t0)")
end

torcjulia.start(main)
