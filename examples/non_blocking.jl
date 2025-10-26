using Base.Threads

num_workers = 4

tasks = [Threads.@spawn begin
            sleep(i)    
            println("Thread $(threadid()) running static task $i")
         end for i in 1:num_workers]

println("main thread (id: $(threadid())) continues immediately (non-blocking)")

wait.(tasks)
println("all tasks completed")