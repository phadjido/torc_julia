include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function op_range(k; A, r)
    A[r] = A[r] .+ k
end

function main()
    num_procs = torcjulia.num_nodes()
    N = 20
    A = torcjulia.sdm_alloc(collect(1:N))

    println("initial: $(A[:])")

    chunk_size = ceil(Int, N / num_procs)
    ranges = [ (i:min(i+chunk_size-1, N)) for i in 1:chunk_size:N ]

    for (i, r) in enumerate(ranges)
        torcjulia.submit(op_range, i, A = A, r = r, qid = i-1, forced_node = true)
    end

    torcjulia.torc_wait()

    println("final: $(A[:])")
end

torcjulia.start(main)
