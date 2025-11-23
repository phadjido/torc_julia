include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

@inline function _op(x::Int64, y::Int64; extra::Int64)::Int64
    x + y + extra
end

function main()
    a = collect(Int64, 1:2000)
    chunksize = UInt64(100); extra = 4

    t0 = time_ns() * 1e-9
    result = torcjulia.torc_scan(_op, a; chunksize = chunksize, mode = "exclusive", extra = extra)
    elapsed = time_ns() * 1e-9 - t0

    println("results (first 50): ", result[1:50])
    println("total time: $elapsed")
end

torcjulia.start(main)
