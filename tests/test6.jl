include("../torc/src/torc.jl")
import .torcjulia

function g(x, y; bias = 0)
    return x + y + bias
end

data = [(i, i * 2) for i in 1:10]  

bias = 1

function main()
    t0 = time_ns() * 1e-9
    res = torcjulia.starmap(g, data; chunksize = 1, bias = bias)
    println("Result: $res")
    println("Total time: $(time_ns() * 1e-9 - t0)")
end

torcjulia.start(main)
