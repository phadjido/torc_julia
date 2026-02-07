    include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
    import .torcjulia

    function work(x)
        x^2
    end

    function main()
        n_tasks = 10; data = 1:n_tasks
        results = torcjulia.map(work, data)

        for (i, res) in enumerate(results)
            println("$(data[i]) -> $res")
        end
    end

    torcjulia.start(main)  