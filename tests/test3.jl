include("../torc/src/torc.jl")
import .torcjulia

using Logging

function montecarlo_pi_part(trials::Int64)
    inside = 0
    for i in 1:trials
        x = rand()
        y = rand()
        if x^2 + y^2 <= 1.0
            inside += 1
        end
    end
    return inside
end

function main()
    total_trials = 300_000_000
    num_tasks = 500
    trials_per_task = div(total_trials, num_tasks)

    start_time = time_ns() * 1e-9
    tasks = [torcjulia.submit(montecarlo_pi_part, trials_per_task) for _ in 1:num_tasks]
    torcjulia.torc_wait(; return_completed = false)
    results = [torcjulia.result(t) for t in tasks]
    total_inside = sum(results)
    pi_estimate = 4.0 * total_inside / total_trials
    end_time = time_ns() * 1e-9

    println("Estimated π ≈ $(round(pi_estimate, digits = 6))")
    println("Total time: $(round(end_time - start_time, digits = 5)) seconds")
end

# torcjulia.set_logger_level(Logging.Warn)
torcjulia.start(main)