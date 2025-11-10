# spawning a task on a specific thread (highest ID in the available thread pool) using ThreadPinning

using Base.Threads
using ThreadPinning

function work()
    println("[SERVER] -> thread $(threadid())")
    sleep(2)
end

ThreadPinning.@spawnat nthreads() work()

sleep(4)