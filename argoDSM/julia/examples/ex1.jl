include(joinpath(@__DIR__, "..", "argobindings.jl"))
using .argobindings 

argobindings.argo_init(1024*1024, 4*1024)  # heap size, cache size

rank = argobindings.argo_node_id()
size = argobindings.argo_number_of_nodes()
println("hello from rank $rank of $size")

n = 10
total_n = n * size
ptr = argobindings.collective_alloc(total_n * sizeof(Float64))
arr = unsafe_wrap(Array{Float64}, Ptr{Float64}(ptr), total_n; own = false)

for i in 1:n
    arr[(rank*n) + i] = rank * 100 + i
end

argobindings.argo_barrier(1)

if rank == 0
    println("Shared array: $(arr)")
end

argobindings.argo_finalize()