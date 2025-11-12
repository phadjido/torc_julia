include("../src/torcjulia.jl")
import .torcjulia

using Crayons, Random, Statistics

function _priority_task(name, priority)
    color = priority == torcjulia.TaskPriority.high ? :red :
            priority == torcjulia.TaskPriority.medium ? :yellow : :green
    println(Crayon(foreground = color)("Task $name with priority $(priority.level) is running")) 
    sleep(0.5)
    nothing
end

function _independent_task(name)
    println(Crayon(foreground=:blue)("Independent task $name started"))
    sleep(0.3 + rand() * 0.2)
end

function main()
    Random.seed!(150)
    num_priority_tasks = 25
    num_independent_tasks = 15

    priorities = [torcjulia.TaskPriority.low, torcjulia.TaskPriority.medium, torcjulia.TaskPriority.high]

    priority_tasks = [
        Dict(:f => ()->_priority_task(i, p), :priority => p)
        for (i, p) in enumerate(rand(priorities, num_priority_tasks))
    ]

    independent_tasks = [
        Dict(:f => ()->_independent_task(i))
        for i in 1:num_independent_tasks
    ]
    
    _ = [torcjulia.submit(t[:f]) for t in independent_tasks]
    _ = [torcjulia.submit(t[:f]; priority = t[:priority]) for t in priority_tasks]
    
    torcjulia.torc_wait()

    println(Crayon(foreground=:magenta)("\nAll tasks completed!"))
end

torcjulia.start(main)
