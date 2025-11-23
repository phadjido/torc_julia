include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function work(; multiplier = 1)
    node = torcjulia.node_id()
    A = [(node*10 + i) * multiplier for i in 1:3]
    sum(A), node
end

function main()
    tasks = torcjulia.spmd(work; multiplier = 1)
    for task in tasks
        res = torcjulia.result(task)
        println("node $(res[2]) -> result = $(res[1])")
    end
end

torcjulia.start(main)