include("../torc/src/torc.jl")
import .torcjulia

function g(x, y)
    s = 0.0
    for i in 1:10_000       
        s += sin(x * i) * cos(y * i)
    end
    s
end

function _add(x, y)
    x + y
end

a = 1:1000; b = 100:-1:1
function main()
    torcjulia.enable_stealing()
    t0 = time_ns() * 1e-9
    results = torcjulia.torc_mapPairs(_add, a, b; chunksize = 1000)
    println("Total time: $(time_ns() * 1e-9 - t0)")
    println("first 10 res elems of the 1st row: ", results[1, 1:10])
    println("last 10 res elems of the 1st row: ", results[1, end-9:end])
    println("first 10 res elems of the last row: ", results[end, 1:10])
    println("last 10 res elems of the last row: ", results[end, end-9:end])

end

torcjulia.start(main)
