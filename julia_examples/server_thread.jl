# Test of the mechanism for launching server threads.
# each MPI process uses a semaphore (Threads.Condition) to allow other threads
# to start once the server thread is running. MPI.Barrier ensures all server
# threads across nodes are active before proceeding to worker threads. Sleep calls simulate timing to verify correct operation.
# if fewer than 2 MPI processes are used, no server thread is created; the thread acts directly as a worker instead.

using MPI

MPI.Init_thread(MPI.THREAD_FUNNELED)
comm = MPI.COMM_WORLD
rank = MPI.Comm_rank(comm)
num_procs = MPI.Comm_size(comm)
const server_ready = Threads.Condition()  

function server_thread(rank)
    println("[ENTRY]: server thread (node: $rank)")
    lock(server_ready) do
        notify(server_ready)
    end
    flush(stdout)
    sleep(5)
    println("[DEPARTURE]: server thread (node: $rank)")

end

function master()
    println("[ENTRY]: master node (-> $rank)")
end

function worker(id, rank) 
    sleep(1)
    println("[ENTRY]: worker $(Threads.threadid()) of node $rank" )
end

use_server = num_procs == 1 ? false : true

println("[ENTRY POINT]: node $rank")

MPI.Barrier(comm)

if use_server
        Threads.@spawn begin
            server_thread(rank)
        end
        lock(server_ready) do
            wait(server_ready)
        end
    end

n = use_server ? Threads.nthreads() - 1 : Threads.nthreads()
roles = Vector{Function}(undef, n)
roles[1] = () -> (rank == 0 ? (master()) : worker(0, rank))
for i in 2:n
    roles[i] = () -> (worker(i, rank))
end

MPI.Barrier(comm)

@Threads.threads :static for i in 1:(n)
    roles[i]()
end

MPI.Barrier(comm)
sleep(6.5)
println("[END]: node $rank")

MPI.Finalize()