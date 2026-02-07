
include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function work(x)
    x^2
end


function main()
    n_tasks = 10; data = 1:n_tasks
    futures = [torcjulia.submit(work, x) for x in data]

    torcjulia.wait(futures)

    for (i, fut) in enumerate(futures)
        res = torcjulia.result(fut)
        println("$(data[i]) -> $res")
    end
end

torcjulia.start(main)   