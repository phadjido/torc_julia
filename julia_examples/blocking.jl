# Demonstrates that the @threads :static loop imposes an implicit barrier,
# meaning the main thread waits for all worker threads to finish their tasks
# before continuing execution beyond the loop 

using Base.Threads

NUM_TASKS = 4

function static_threads_()
    println("main starts (thread $(threadid()))")

    @threads :static for i in 1:NUM_TASKS
        sleep(i)
        println("thread $(threadid()) executing task $i")
        
    end

    println("all threads finished — main thread (id: $(threadid())) continues now")
end

static_threads_()