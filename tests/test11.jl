include("../torc/src/torc.jl")
import .torcjulia

function is_even(x)
    x % 2 == 0
end

data = 1:100_000

function main()
    t0 = time_ns() * 1e-9

    filtered_data = torcjulia.torc_filter(is_even, data; chunksize = 10_000)

    println("Filtered length: ", length(filtered_data))
    println("Sample output: ", filtered_data[1:10])
    println("Execution time: $(time_ns() * 1e-9 - t0)")
end

torcjulia.start(main)
