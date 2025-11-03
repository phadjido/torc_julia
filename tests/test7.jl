include("../torc/src/torc.jl")
import .torcjulia
using Random

Random.seed!(1234)  
mat = rand(1:15, 10_000, 100)
# mat = fill(3, 10_000, 10_000) 
# mat2 = fill(3, 10_000, 10_000) 

function _op(a, b, c)
    # c just to check extra args pass
    a + b
end

function main()
    start_time = time_ns() * 1e-9
    res1d = torcjulia.reduce(
        _op,
        mat;
        args = (2,),
        chunksize = 20,
        direction = :column
    )
    end_time = time_ns() * 1e-9
    println("Result (1D, column-wise): $res1d")
    println("Total time: $(round(end_time - start_time, digits = 5)) seconds\n")

    start_time = time_ns() * 1e-9
    res2d_col = torcjulia.reduce(
        _op,
        mat;
        args = (2,),
        chunksize = 500,
        direction = :column,
        mode = "2d"
    )
    end_time = time_ns() * 1e-9
    println("Result (2D, column-first): $res2d_col")
    println("Total time: $(round(end_time - start_time, digits = 5)) seconds\n")

    start_time = time_ns() * 1e-9
    res2d_row = torcjulia.reduce(
        _op,
        mat;
        args = (2,),
        chunksize = 200,
        direction = :row,
        mode = "2d"
    )
    end_time = time_ns() * 1e-9
    println("Result (2D, row-first): $res2d_row")
    println("Total time: $(round(end_time - start_time, digits = 5)) seconds\n")
end

torcjulia.start(main)