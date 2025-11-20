using MPI

function shm_alloc_2d(T::Type, nrows::Int, ncols::Int, comm = MPI.COMM_WORLD; lowlevel = false)
    rank = MPI.Comm_rank(comm)

    win, arr_local = MPI.Win_allocate_shared(Array{T}, (rank==0 ? (nrows, ncols) : (0,0)), comm)

    if rank != 0
        if lowlevel
            _, _, ptr = MPI.Win_shared_query(win, 0)
            arr_local = unsafe_wrap(Array{T}, Ptr{T}(ptr), (nrows, ncols); own = false)
        else
            arr_local = MPI.Win_shared_query(Array{T}, (nrows, ncols), win; rank = 0)
        end
    end

    return win, arr_local
end

function main()
    MPI.Init()
    comm = MPI.COMM_WORLD
    rank = MPI.Comm_rank(comm)
    nprocs = MPI.Comm_size(comm)

    nrows = 6
    ncols = 4

    win, arr_local = shm_alloc_2d(Float64, nrows, ncols, comm; lowlevel = false) 

    MPI.Barrier(comm)

    rows_per_rank = ceil(Int, nrows / nprocs)
    start_row = rank * rows_per_rank + 1
    end_row = min((rank+1)*rows_per_rank, nrows)

    for i in start_row:end_row
        for j in 1:ncols
            arr_local[i,j] = i*10 + j + rank*100
        end
    end

    MPI.Barrier(comm)
    sleep(rank * 2)
    println("rank $rank arr = ", arr_local)

    MPI.free(win)
    MPI.Finalize()
end

main()