# simple example of assigning tasks to worker threads using @spawn
# explicit blocking exec via fetch

using Base.Threads

const tasks = [Dict(:id => i, :status => "pending", :result => nothing) for i in 1:10]

function worker_thread(task)
    task[:status] = "done"
    task[:result] = task[:id]^2
end

futures = Vector{Task}(undef, length(tasks))

for i in 1:length(tasks)
    futures[i] = Threads.@spawn worker_thread(tasks[i])
end

for f in futures
    fetch(f)
end

for t in tasks
    println(t)
end
