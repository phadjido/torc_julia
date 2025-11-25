include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

using MPI

const N = 10
const A = zeros(Int, N)

function work()
    println("node $(torcjulia.node_id()) -> A = $A")
end

function bcast_task()
    comm = MPI.COMM_WORLD
    MPI.Bcast!(A, comm)
end

function main()
    for i in 1:N
        A[i] = 100 * (i-1)
    end

    torcjulia.spmd(bcast_task)
    torcjulia.spmd(work)
end

torcjulia.start(main)