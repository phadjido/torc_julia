# demonstrates how julia maintains object references across threads.
# The producer waits for the worker to create a result, then accesses it.
# By printing objectid(), we can see that both threads are referring to the same object,
# illustrating Julia's rc mechanism for memory management.

using Base.Threads

shared_data = Dict{Symbol, Any}()
const cond = Threads.Condition()

function producer()
    println("thread 1 (producer): creating dict...")
    shared_data[:ready] = false

    lock(cond) do
        while !haskey(shared_data, :result)
            wait(cond)
        end
    end

    println("thread 1 (producer): received result -> $(shared_data[:result]) with object id: $(objectid(shared_data[:result]))")
end

function worker()
    println("thread 2 (worker): computing...")
    sleep(1) 
    result = [i^2 for i in 1:5]

    println("thread 2 created result -> $result with object id: $(objectid(result))")

    lock(cond) do
        shared_data[:result] = result
        notify(cond)  
    end
end

@threads for i in 1:2
    if i == 1
        producer()
    else
        worker()
    end
end