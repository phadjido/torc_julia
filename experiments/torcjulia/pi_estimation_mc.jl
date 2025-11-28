# parallel monte carlo estimation of π using torcjulia

include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

const INTERVAL = 50000
const NUM_TASKS = 500

function _mc_pi(trials::Int64)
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
    total_trials = INTERVAL ^ 2 
    trials_per_task = div(total_trials, NUM_TASKS)

    start_time = time_ns() * 1e-9
    tasks = [torcjulia.submit(_mc_pi, trials_per_task) for _ in 1:NUM_TASKS]
    torcjulia.torc_wait()
    end_time = time_ns() * 1e-9
    
    results = [torcjulia.result(t) for t in tasks]
    total_inside = sum(results)
    pi_estimate = 4.0 * total_inside / total_trials

    println("estimated π ≈ $(round(pi_estimate, digits = 6))")
    println("total time: $(round(end_time - start_time, digits = 5)) secs")
end

torcjulia.start(main)