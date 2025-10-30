include("../torc/src/torc.jl")
import .torcjulia
using Random

mat = rand(1:300_000, 10_000, 100)

function _op(a, b, c)
    # max(a, b)
    min(a, b)
    # a + b + c
end

function main()
    start_time = time_ns() * 1e-9
    res = torcjulia.reduce(
        _op,
        mat;
        args = (2,),
        chunksize = 100,
        direction = :column
    )
    end_time = time_ns() * 1e-9
    
    println("Result: $res")
    println("Total time: $(round(end_time - start_time, digits = 5)) seconds")
end

torcjulia.start(main)