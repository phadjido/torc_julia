# Demonstrates that Threads.@spawn launches tasks asynchronously,
# so the main thread continues immediately without waiting for the spawned tasks.
# Using `wait.(tasks)` ensures that the main thread waits for all tasks to complete
# before proceeding.

using Base.Threads

NUM_TASKS = 4

tasks = [Threads.@spawn begin
            sleep(i)    
            println("thread $(threadid()) running task $i")
         end for i in 1:NUM_TASKS]

println("main thread (id: $(threadid())) continues immediately (non-blocking)")

wait.(tasks)
println("all tasks completed")