include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

@inline function is_even(x::Int)
    x % 2 == 0
end

data = 1:100_000

function main()
    t0 = time_ns() * 1e-9

    filtered_data = torcjulia.torc_filter(is_even, data; chunksize = UInt(2_000))

    elapsed = time_ns() * 1e-9 - t0
    
    println("filtered res size: ", length(filtered_data))
    println("first 10 filtered samples: ", filtered_data[1:10])
    println("total time: $elapsed")

end

torcjulia.start(main)