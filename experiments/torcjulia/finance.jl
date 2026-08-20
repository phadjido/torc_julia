include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia
using Statistics
using Printf
using Random

"""
    Price a European Call Option using Monte Carlo simulation.

    Parameters:
    - S0: Current underlying asset price
    - K: Strike price
    - T: Time to maturity (in years)
    - r: Risk-free interest rate (annualized)
    - sigma: Volatility of the underlying asset (annualized)
    - n_simulations: Number of simulated price paths
"""


function mc_worker(args::Tuple{Int, Float64, Float64, Float64, Float64})
    chunk_size, S0_drift, K, _, diffusion = args
    rng = Random.Xoshiro()

    local_sum = 0.0
    local_sum_squared = 0.0

    BATCH_SIZE = 1024
    z_buf = Vector{Float64}(undef, BATCH_SIZE)

    full_batches, rem_items = divrem(chunk_size, BATCH_SIZE)

    for _ in 1:full_batches
        randn!(rng, z_buf)
        @fastmath @inbounds for i in 1:BATCH_SIZE
            st = S0_drift * exp(diffusion * z_buf[i])
            payoff = max(st - K, 0.0)
            local_sum += payoff
            local_sum_squared += payoff * payoff
        end
    end

    if rem_items > 0
        randn!(rng, view(z_buf, 1:rem_items))
        @fastmath @inbounds for i in 1:rem_items
            st = S0_drift * exp(diffusion * z_buf[i])
            payoff = max(st - K, 0.0)
            local_sum += payoff
            local_sum_squared += payoff * payoff
        end
    end

    return (local_sum, local_sum_squared)
end

function monte_carlo_call_price_torc(S0::Real, K::Real, r::Real, sigma::Real, T::Real, n_simulations::Int=100_000)
    drift = (r - 0.5 * sigma^2) * T
    diffusion = sigma * sqrt(T)
    S0_drift = Float64(S0 * exp(drift))

    n_workers = torcjulia.num_workers()
    q, rem_val = divrem(n_simulations, n_workers)
    chunks = [q + (w <= rem_val ? 1 : 0) for w in 1:n_workers]
    println("Number of workers: $n_workers, Chunk sizes: $chunks")

    tasks = [(c, S0_drift, Float64(K), Float64(drift), Float64(diffusion)) for c in chunks]
    results = torcjulia.map(mc_worker, tasks)

    total_payoff = sum(result[1] for result in results)
    total_payoff_squared = sum(result[2] for result in results)

    discounted_factor = exp(-r * T)
    mean_payoff = total_payoff / n_simulations
    option_price = discounted_factor * mean_payoff

    variance = (total_payoff_squared / n_simulations) - mean_payoff^2
    standard_error = discounted_factor * sqrt(max(variance, 0.0) / n_simulations)
    return option_price, standard_error
end

function main()
    S0 = 100.0
    K = 105.0
    T = 1.0
    r = 0.05
    sigma = 0.2
    simulations = 500_000_000

    # Warm-up run to eliminate JIT latency from benchmark timing
    monte_carlo_call_price_torc(S0, K, r, sigma, T, 10_000)

    t0 = torcjulia.gettime()
    price, se = monte_carlo_call_price_torc(S0, K, r, sigma, T, simulations)
    t1 = torcjulia.gettime()

    @printf("European Call Price: %.4f +/- %.4f\n", price, se)
    @printf("Torc Function Time: %.4f seconds\n", t1 - t0)
end

torcjulia.start(main)