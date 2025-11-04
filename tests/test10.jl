include("../torc/src/torc.jl")
import .torcjulia

function square_(x)
    x * x
end

function reduce_(x, y)
    x + y
end

data = 1:100_000

function main()
    t0 = time_ns() * 1e-9

    result = torcjulia.torc_mapReduce(square_, reduce_, data; chunksize = 50_000)

    println("Result: ", result)
    println("Expected: ", sum(x -> x*x, data))
    println("Execution time: $(time_ns() * 1e-9 - t0)")
end

torcjulia.start(main)
