include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

using Printf

function _partial_sum(A, n)
    me = torcjulia.node_id()
    size = torcjulia.num_nodes()

    torcjulia.torc_argo_barrier(1)

    local_sum = 0.0
    for i = me+1:size:n
        local_sum += A[i]
    end

    @printf("[Node %d] Partial sum = %8.2f\n", me, local_sum)

    A[n + me + 1] = local_sum

    torcjulia.torc_argo_barrier(1)

    if me == 0
        total_sum = 0.0
        for i = n+1:n+size
            total_sum += A[i]
        end
        @printf("\n[Node 0] Total sum across all nodes = %8.2f\n", total_sum)
    end
end

function main()
    n = 64; N = torcjulia.num_nodes()
    A = torcjulia.argo_dsm_alloc((Int(n+N),), Int)

    A[1:n] = [i * 1 for i in 1:n]; A[n+1:n+N] = [0 for _ in 1:N]

    println("Initial array:")
    for i in 1:n
        @printf("  A[%2d] = %8.2f\n", i-1, A[i])
    end

    for i in 1:N
        torcjulia.submit(_partial_sum, A, n, qid = i-1)
    end

    torcjulia.torc_wait()
end

heap = 1024*1024; cache = 1024*4
torcjulia.argo_init(heap, cache)
torcjulia.start(main)