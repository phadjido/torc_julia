include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

using Random

Random.seed!(1234)  
mat = rand(1:15, 1_000, 100)
# mat = fill(3, 10_000, 10_000) 
# mat2 = fill(3, 10_000, 10_000) 

function _op(a, b, c)
    # c just to check extra args pass
    a + b
end

function main()
    torcjulia.enable_stealing()
    
    start_time = time_ns() * 1e-9
    res1d_col = torcjulia.torc_reduce(
        _op,
        mat;
        args = (2,),
        chunksize = UInt(500),
        direction = :column
    )
    end_time = time_ns() * 1e-9
    println("result (1D, column-wise): $res1d_col")
    println("total time: $(round(end_time - start_time, digits = 5)) seconds")

    start_time = time_ns() * 1e-9
    res1d_row = torcjulia.torc_reduce(
        _op,
        mat;
        args = (2,),
        chunksize = UInt(20),
        direction = :row
    )
    end_time = time_ns() * 1e-9
    println("result (1D, row-wise): $res1d_row")
    println("total time: $(round(end_time - start_time, digits = 5)) seconds")

    start_time = time_ns() * 1e-9
    res2d_col = torcjulia.torc_reduce(
        _op,
        mat;
        args = (2,),
        chunksize = UInt(500),
        direction = :column,
        mode = "2d"
    )
    end_time = time_ns() * 1e-9
    println("result (2D, column-first): $res2d_col")
    println("total time: $(round(end_time - start_time, digits = 5)) seconds")

    start_time = time_ns() * 1e-9
    res2d_row = torcjulia.torc_reduce(
        _op,
        mat;
        args = (2,),
        chunksize = UInt(20),
        direction = :row,
        mode = "2d"
    )
    end_time = time_ns() * 1e-9
    println("result (2D, row-first): $res2d_row")
    println("total time: $(round(end_time - start_time, digits = 5)) seconds")
end

torcjulia.start(main)