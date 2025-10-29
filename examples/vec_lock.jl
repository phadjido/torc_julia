# demonstrating how spin locks (semaphores) can be used
# to synchronize access to a shared resource among multiple threads.

using Base.Threads

lock_ = SpinLock()
shared_vec = Vector{Int}()

function prod(id, n)
    for i in 1:n
        lock(lock_)
        push!(shared_vec, id * 10 + i)
        println("producer $id -> $(id * 10 + i)")
        sleep(0.4)
        unlock(lock_)
    end
end

function cons(total)
    while true
        if length(shared_vec) >= total
            println("consumer result -> $shared_vec")
            break
        end
    end
end

n_per_prod = 5
@threads for tid in 1:3
    if tid <= 2
        prod(tid, n_per_prod)
    else
        cons(2 * n_per_prod)
    end
end
