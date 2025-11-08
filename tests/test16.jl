include("../torc/src/torc.jl")
import .torcjulia

function _op(x, y)
    x + y
end

a = 1:2000
a_vec = collect(a)
chunksize = 20

function main()
    # torcjulia.enable_stealing()
    t0 = time_ns() * 1e-9

    result = torcjulia.torc_scan(_op, a_vec; chunksize = UInt64(100), mode = "exclusive")

   
    println("Execution time: $(time_ns() * 1e-9 - t0)")
    println("Result: ", result[1:50])
end

torcjulia.start(main)
