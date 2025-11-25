include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

@inline function g(x::Int, y::Int)
    s::Float64 = 0.0
    @inbounds @simd for i in 1:5_000
        s += sin(x * i) * cos(y * i)
    end
    
    s
end

@inline function reduce_(x::Float64, y::Float64)
    x + y
end

a = 1:2000; b = 100:-1:1

function main()
    # torcjulia.enable_stealing()
    t0 = time_ns() * 1e-9

    result = torcjulia.torc_mapPairsReduce(g, reduce_, a, b; chunksize = UInt(500))

    elapsed = time_ns() * 1e-9 - t0

    println("result: ", result)
    println("total time: $elapsed")
end

torcjulia.start(main)
