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

    println("thread 1 (producer): received result:")
    println(shared_data[:result])
    println("thread 1 sees object id: ", objectid(shared_data[:result]))
end

function worker()
    println("thread 2 (worker): computing...")
    sleep(1) 
    result = [i^2 for i in 1:5]

    println("thread 2 created result with object id: ", objectid(result))

    lock(cond) do
        shared_data[:result] = result
        notify(cond)  
    end

    println("thread 2 (worker): stored the result.")
end

@threads for i in 1:2
    if i == 1
        producer()
    else
        worker()
    end
end