include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

@inline function square_(x::T)::T where {T<:Number}
    x * x
end

@inline function reduce_(x::T, y::T)::T where {T<:Number}
    x + y
end

data = 1:5_000

function main()
    t0 = time_ns() * 1e-9

    result = torcjulia.torc_mapReduce(square_, reduce_, data; chunksize = UInt(500))
    elapsed = time_ns() * 1e-9 - t0

    print("result: ", result)
    println(" | expected: ", sum(x -> x*x, data))
    println("total time: $elapsed")
    
end

torcjulia.start(main)
