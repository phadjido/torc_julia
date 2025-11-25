include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function work(x)
    sleep(0.2)
    x^2
end

function main()
    ntasks = 20
    inputs = 1:ntasks

    t0 = time_ns() * 1e-9

    tasks = [torcjulia.submit(work, x) for x in inputs]

    torcjulia.torc_wait()

    elapsed = time_ns() * 1e-9 - t0

    for (i, task) in enumerate(tasks)
        x = inputs[i]
        y = torcjulia.result(task)
        println("res: $x^2 = $y")
    end

    println("total time: $elapsed")
end

torcjulia.start(main)