include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

# function g(x, y)
#     s = 0.0
#     for i in 1:10_000       
#         s += sin(x * i) * cos(y * i)
#     end
#     s + bias
# end

function _add(x, y)
    x + y
end

a = 1:100_000; b = 100_000:-1:0
function main()
    t0 = time_ns() * 1e-9
    results = torcjulia.torc_map(_add, a, b; chunksize = UInt(500))
    println("Total time: $(time_ns() * 1e-9 - t0)")
    println("first 10 res elems: ", results[1:10])
end

torcjulia.start(main)
