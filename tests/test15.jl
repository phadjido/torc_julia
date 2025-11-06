include("../torc/src/torc.jl")
import .torcjulia

function g(x, y)
    s = 0.0
    for i in 1:5_000       
        s += sin(x * i) * cos(y * i)
    end
    s
end

function reduce_(x, y)
    x + y
end

a = 1:2000; b = 100:-1:1

function main()
    torcjulia.enable_stealing()
    t0 = time_ns() * 1e-9

    result = torcjulia.torc_mapPairsReduce(g, reduce_, a, b; chunksize = 500)

    println("Result: ", result)
    println("Execution time: $(time_ns() * 1e-9 - t0)")
end

torcjulia.start(main)
