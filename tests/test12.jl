using MPI
include("../torc/src/torc.jl")
import .torcjulia

_size = MPI.Comm_size(MPI.COMM_WORLD)
rank = MPI.Comm_rank(MPI.COMM_WORLD)

function _mpi_gather_task()
    local_val = [rank + 1]
    all_vals = MPI.gather(local_val, MPI.COMM_WORLD)
    if rank == 0
        println("Outside TORC (Gather) -> ", vcat(all_vals...))
    end
end

_mpi_gather_task()

function _torc_mpi_gather_task()
    user_comm = MPI.COMM_WORLD  
    _rank = MPI.Comm_rank(user_comm)
    local_val = [_rank + 1] 
    all_vals = MPI.gather(local_val, user_comm)

    if _rank == 0
        println("Inside TORC (Gather) -> ", vcat(all_vals...))
    end
end

function torc_gather()
    _ = [torcjulia.submit(_torc_mpi_gather_task, qid = i) for i in 0:_size - 1]
    torcjulia.torc_wait()
      
end

torcjulia.start(torc_gather; MPI_finalize = false) 

function _mpi_allreduce_task()
    local_val = rank + 1
    total_sum = MPI.Allreduce(local_val, +, MPI.COMM_WORLD)
    if rank == 0
        println("Outside TORC (All Reduce) -> ", total_sum)
    end
end

_mpi_allreduce_task()

function _torc_mpi_allreduce_task()
    user_comm = MPI.COMM_WORLD  
    _rank = MPI.Comm_rank(user_comm)
    local_val = [_rank + 1] 
    total_sum = MPI.Allreduce(local_val, +, user_comm)
    if rank == 0
        println("Inside TORC (All Reduce) -> ", total_sum)
    end
end

function torc_allreduce()
    _ = [torcjulia.submit(_torc_mpi_allreduce_task, qid = i) for i in 0:_size - 1]
    torcjulia.torc_wait()
      
end

torcjulia.start(torc_allreduce; MPI_finalize = true) 