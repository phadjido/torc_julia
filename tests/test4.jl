include("../torc/src/torc.jl")
import .torcjulia

using Logging

function work(; multiplier = 1)
    node = torcjulia.node_id()
    A = [(node*10 + i) * multiplier for i in 1:3]
    return sum(A)
end

function main()
    tasks = torcjulia.spmd(work; multiplier = 2)
    for (i, t) in enumerate(tasks)
        println("Node $i result = $(torcjulia.result(t))")
    end
end

torcjulia.start(main)
