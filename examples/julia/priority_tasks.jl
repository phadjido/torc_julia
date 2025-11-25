include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

using Crayons, Random, Statistics

function priority_task_func(i, p)
    color = p == torcjulia.TaskPriority.high ? :red :
            p == torcjulia.TaskPriority.medium ? :yellow : :green
    println(Crayon(foreground=color)("Task $i [priority: $(p.level)] started"))
    n = 800 + rand(0:500)
    s = sum(rand(n, n)) / n^2
    sleep(0.2 + rand() * 0.2)
    println(Crayon(foreground=color)("Task $i [priority: $(p.level)] finished (avg=$s)"))
    return s
end

function independent_task_func(i)
    println(Crayon(foreground=:blue)("Independent task $i started"))
    N = rand(3_000:5_000)
    primes = [n for n in 2:N if all(n % d != 0 for d in 2:floor(Int, sqrt(n)))]
    avg_prime = mean(primes)
    sleep(0.3 + rand() * 0.2)
    println(Crayon(foreground=:blue)("Independent task $i finished (avg prime = $(round(avg_prime, digits=2)))"))
    avg_prime
end

function main()
    torcjulia.enable_stealing()
    Random.seed!(150)
    num_priority_tasks = 25
    num_independent_tasks = 15

    priorities = [torcjulia.TaskPriority.low, torcjulia.TaskPriority.medium, torcjulia.TaskPriority.high]

    for i in 1:num_independent_tasks
        torcjulia.submit(independent_task_func, i)
    end

    for (i, p) in enumerate(rand(priorities, num_priority_tasks))
        torcjulia.submit(priority_task_func, i, p; priority = p)
    end

    torcjulia.torc_wait()
    println(Crayon(foreground=:magenta)("\nAll tasks completed!"))
end

torcjulia.start(main)