# demo of SDM feature (with MPI windows) for 2D array
# allocates a 2D shared array, initializes it on node 0, submits tasks
# to update individual rows, waits for completion, then prints the final array

include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function _op_2d(A, row)
    Ncol = size(A, 2)
    for j in 1:Ncol
        A[row, j] += 10 * row + j
    end
    println("node $(torcjulia.node_id()) completes update of row $row")
end

function main()
    Nrow = torcjulia.num_nodes(); Ncol = 3  
    A = torcjulia.shm_alloc((Int(Nrow), Ncol), Int)

    if torcjulia.node_id() == 0
        for i in 1:Nrow, j in 1:Ncol
            A[i, j] = 100 * (i - 1) + j
        end
    end

    println("initial 2D shared array -> $A")
    
    for i in 1:Nrow
        torcjulia.submit(_op_2d, A, i, qid = i-1, forced_node = true)
    end

    torcjulia.torc_wait()

    println("updated 2D shared array -> $A")
end

torcjulia.start(main)