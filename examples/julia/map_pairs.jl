include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

@inline function g(x::Int, y::Int)
    s::Float64 = 0.0
    @inbounds @simd for i in 1:10_000
        s += sin(x * i) * cos(y * i)
    end
    s
end

@inline function _add(x::T, y::T) where {T<:Number}
    x + y
end

a = 1:1000; b = 100:-1:1
function main()
    # torcjulia.enable_stealing()
    t0 = time_ns() * 1e-9
    results = torcjulia.torc_mapPairs(g, a, b; chunksize = UInt(1000))
    elapsed = time_ns() * 1e-9 - t0
    
    println("first 10 res elems of the 1st row: ", results[1, 1:10])
    println("last 10 res elems of the 1st row: ", results[1, end-9:end])
    println("first 10 res elems of the last row: ", results[end, 1:10])
    println("last 10 res elems of the last row: ", Float64.(results[end, end-9:end]))
    println("total time: $elapsed")

end

torcjulia.start(main)
