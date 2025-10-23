include(joinpath(@__DIR__, "./src/torc.jl"))

function work()
    println("Node $(torcjl.node_id()) running work with $(torcjl.num_local_workers()) threads && $(torcjl.num_workers())")
end


function main()
    torcjl.start(work)
end


main()