include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function _work(a, b; c=0, d=0)
    sleep(0.1 + 0.05*rand())
    return a + b + c + d
end

function main()
    pos_args = [(1, 2), (3, 4), (5, 6)]
    kw_args = [(; c = 10, d = 20), (; c = 5, d = 15), (; c = 0, d = 0)]

    tasks = [
        torcjulia.submit(_work, args...; kwargs...) 
        for (args, kwargs) in zip(pos_args, kw_args)
    ]

    for (i, t) in enumerate(tasks)
        println("Task $i positional args: ", torcjulia.input(t))
        println("Task $i keyword args: ", torcjulia.kw_input(t))
    end

    torcjulia.torc_wait(tasks)

    results = [torcjulia.result(t) for t in tasks]
    println("Results: ", results)
end

torcjulia.start(main)
