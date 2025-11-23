include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function g(x, y, extra; bias = 0)
    (x + y + bias) * extra
end

data = [(i, i * 2) for i in 1:50]  

bias = 4; extra = 2

function main()
    start_time = time_ns() * 1e-9
    res = torcjulia.torc_starmap(g, data; chunksize = UInt(5), args = (extra,), bias = bias)
    end_time = time_ns() * 1e-9

    println("result -> $res")
    println("total time: $(round(end_time - start_time, digits = 5)) secs")

end

torcjulia.start(main)