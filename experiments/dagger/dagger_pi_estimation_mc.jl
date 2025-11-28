# parallel monte carlo estimation of π using Dagger

using Distributed

const n_workers = parse(Int, get(ENV, "NUM_WORKERS", "4"))
addprocs(n_workers)

using Dagger
using Random

@everywhere const INTERVAL = 50_000
@everywhere const NUM_TASKS = 500

@everywhere function _mc_pi(trials::Int64)
    inside = 0
    for _ in 1:trials
        x = rand()
        y = rand()
        inside += ifelse(x^2 + y^2 <= 1.0, 1, 0)
    end
    return inside
end

function main()
    total_trials = INTERVAL^2
    trials_per_task = div(total_trials, NUM_TASKS)

    start_time = time()

    futures = [
        Dagger.spawn(_mc_pi, trials_per_task)
        for _ in 1:NUM_TASKS
    ]

    res = fetch.(futures)
    
    total_inside = sum(res)

    pi_estimate = 4.0 * total_inside / total_trials
    elapsed = time() - start_time

    println("estimated π ≈ $(round(pi_estimate, digits=6))")
    println("total time: $(round(elapsed, digits=5)) secs")
end

main()

