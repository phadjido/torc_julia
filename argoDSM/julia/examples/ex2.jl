include(joinpath(@__DIR__, "..", "argobindings.jl"))
using .argobindings

argobindings.argo_init(1024*1024, 4*1024)

rank = argobindings.argo_node_id()
size = argobindings.argo_number_of_nodes()

n = 10
ptr = argobindings.collective_alloc(n * sizeof(Float64))
arr = unsafe_wrap(Array{Float64}, Ptr{Float64}(ptr), n; own=false)

for i in 1:n
    arr[i] = i + rank
end

argobindings.argo_barrier(1)

if rank == 0
    total_sum = sum(arr)
    println("Total sum across nodes: $total_sum")
end

argobindings.argo_finalize()