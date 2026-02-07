include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

sum = 0

function work(x)
    x^2
end

function cb(task_res)
    global sum
    sum += task_res
end

function main()
    n = 10; data = 1:n
    _ = [torcjulia.submit(work, x; callback = cb) for x in data]
    torcjulia.wait()

    println("Sum of squares from 1 to $n is $sum")
end

torcjulia.start(main)