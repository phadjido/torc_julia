using MPI

function main()
    MPI.Init()
    comm = MPI.COMM_WORLD
    rank = MPI.Comm_rank(comm)
    nprocs = MPI.Comm_size(comm)

    size = 20
    win, arr_local = MPI.Win_allocate_shared(Array{Float64}, (rank == 0 ? size : 0,), comm)

    if rank != 0
        arr_local = MPI.Win_shared_query(Array{Float64}, (size,), win; rank = 0) # high-level approach

        # low-level approach
        # _, _, ptr = MPI.Win_shared_query(win, 0)
        # arr_local = unsafe_wrap(Array{Float64}, Ptr{Float64}(ptr), (size,); own = false) 
    end

    MPI.Barrier(comm)

    chunk_size = ceil(Int, size / nprocs)
    start_idx = rank * chunk_size + 1
    end_idx = min((rank + 1) * chunk_size, size)

    for i in start_idx:end_idx
        arr_local[i] = i * (rank + 1) 
    end

    MPI.Barrier(comm)
    sleep(rank) 
    println("rank $rank arr = ", arr_local)

    MPI.free(win)
    MPI.Finalize()
end

main()