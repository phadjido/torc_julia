include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

using Printf

function _op(A, n)
    me = torcjulia.node_id()
    size = torcjulia.num_nodes()

    @printf("[Node %d] Shared array pointer: %p\n", me, pointer_from_objref(A))
    torcjulia.torc_argo_barrier(1)

    @printf("[Node %d] Starting updates (total nodes: %d)\n", me, size)
    torcjulia.torc_argo_barrier(1)

    for i = me+1:size:n
        A[i] = 100*me + (i-1)
    end

    torcjulia.torc_argo_barrier(1)
    @printf("[Node %d] Finished updates\n", me)

    torcjulia.torc_argo_barrier(1)
    if me == 0
        println("\n[Node 0] Shared array after updates:")
        for i = 1:n
            @printf("  A[%2d] = %8.2f\n", i-1, A[i])
        end
    end

    torcjulia.torc_argo_barrier(1)
    if me == 1
        println("\n[Node 1] Shared array seen by node 1:")
        for i = 1:n
            @printf("  A[%2d] = %8.2f\n", i-1, A[i])
        end
    end
end

function main()
    n = 64
    A = torcjulia.argo_dsm_alloc((Int(n),), Float64)

    for i = 1:n
        A[i] = 0.0
    end

    println("\nInitial shared array:")
    for i = 1:n
        @printf("  A[%2d] = %8.2f\n", i-1, A[i])
    end

    N = torcjulia.num_nodes()
    for i in 1:N
        torcjulia.submit(_op, A, n, qid = i-1)
    end

    torcjulia.torc_wait()

    println("\nFinal shared array in main:")
    for i = 1:n
        @printf("  A[%2d] = %8.2f\n", i-1, A[i])
    end
end

heap = 1024*1024; cache = 1024*4
torcjulia.argo_init(heap, cache)
torcjulia.start(main)