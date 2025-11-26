# demo of SDM feature (with MPI windows)
# allocates a shared array, initializes it on node 0 and submits
# num_nodes tasks (one per node). Waits for all tasks to finish, then prints the final updated (shared) array

include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function _op(x; A)
    A[x] += 99 * (x + 1)
    println("node $(torcjulia.node_id()) completes update of A[$x]")
end

function main()
    N = torcjulia.num_nodes()
    A = torcjulia.shm_alloc((Int(N),), Int)

    if torcjulia.node_id() == 0
        for i in 1:N
            A[i] = 100 * (i - 1)
        end
    end

    println("initial shared array -> $A")

    for i in 1:Int(N)
        torcjulia.submit(_op, i, A = A, qid = i-1, forced_node = true)
    end

    torcjulia.torc_wait()

    println("updated shared array -> $A")
end


torcjulia.start(main)