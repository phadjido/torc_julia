include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

using Crayons

const PRIORITY_COLOR = Dict(
    :low    => :green,
    :medium => :yellow,
    :high   => :red
)

function work(i, p)
    cr = Crayon(foreground = PRIORITY_COLOR[p.level])
    sleep(0.5)
    println(cr("Task $i finished (priority = $(p.level))"))
end

function main()
    priorities = vcat(fill(torcjulia.TaskPriority.low, 8), fill(torcjulia.TaskPriority.medium, 8), fill(torcjulia.TaskPriority.high, 8))

    for (i, p) in enumerate(priorities)
        torcjulia.submit(work, i, p; priority = p)
    end

    torcjulia.wait()
end

torcjulia.start(main)