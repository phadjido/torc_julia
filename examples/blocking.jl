using Base.Threads

function static_threads_()
    println("Main starts (thread $(threadid()))")

    @threads :static for i in 1:4
        sleep(i)
        println("Thread $(threadid()) executing task $i")
        
    end

    println("all threads finished — main thread (id: $(threadid())) continues now")
end

static_threads_()