# demonstrates how submitting work to threads with @spawn updates the `:out` field
# of a task dictionary once the future completes. 
# similar to how torc handles the entire asynchronous computation/workflow
    
using Base.Threads

mutable struct Task
    desc::Dict{Symbol,Any}   
end

function worker_fn(task::Dict, f::Function, args...)
    task[:args] = args
    task[:out] = f(args...)
end

function submit(f1::Function, f2::Function, arg1, arg2)
    dict1 = Dict{Symbol, Any}(:args => nothing, :out => nothing, )
    dict2 = Dict{Symbol, Any}(:args => nothing, :out => nothing)
    fut1 = @spawn worker_fn(dict1, f1, arg1)
    fut2 = @spawn worker_fn(dict2, f2, arg2)

    return Task(dict1), Task(dict2), fut1, fut2
end

function work(x)
    sleep(2) 
    return x^2
end

println("main thread: submitting work to other threads")
task1, task2, fut1, fut2 = submit(work, work, 3, 5)

println("after submit:")
println("Task1:", task1.desc)
println("Task2:", task2.desc)

# sleep(6)
fetch(fut1); fetch(fut2)

println("after wait:")
println("Task1:", task1.desc)
println("Task2:", task2.desc)
