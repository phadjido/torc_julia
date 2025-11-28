# parallel global optimization of the rosenbrock function using the hooke-jeeves algorithm
# distributes chunks of trials across tasks with Distributed for concurrent execution

using Distributed

using Random, LinearAlgebra, Printf, Distributions

const RHO_BEGIN = 0.9
const EPSMIN = 1e-6
const MAX_ITER = 5000
const LOW = -5.0
const HIGH = 5.0

const NVARS = 32
const NTRIALS = 65536
const NTASKS = 500

n_workers = parse(Int64, get(ENV, "NUM_WORKERS", "4"))
addprocs(n_workers)

@everywhere using Random, LinearAlgebra, Distributions

@everywhere begin
    RHO_BEGIN = $RHO_BEGIN
    EPSMIN = $EPSMIN
    MAX_ITER = $MAX_ITER
    LOW = $LOW
    HIGH = $HIGH

    @inline function rosenbrock(x :: Vector{Float64}) :: Float64
        result = 0.0
        @inbounds for i in 1:(length(x)-1)
            diff = x[i+1] - x[i]^2
            result += 100.0 * diff^2 + (1.0 - x[i])^2
        end
        return result
    end

    function exploratory_move!(x :: Vector{Float64}, delta :: Vector{Float64}, fbefore :: Float64, obj_fn :: Function) :: Tuple{Float64, Int}
        fmin = fbefore
        funevals = 0
        n = length(x)
        @inbounds for i in 1:n
            orig = x[i]
            x[i] = orig + delta[i]
            fplus = obj_fn(x)
            funevals += 1
            if fplus < fmin
                fmin = fplus
            else
                delta[i] = -delta[i]
                x[i] = orig + delta[i]
                fminus = obj_fn(x)
                funevals += 1
                if fminus < fmin
                    fmin = fminus
                else
                    x[i] = orig
                end
            end
        end
        return fmin, funevals
    end

    function _hj_trial(x0 :: Vector{Float64}, obj_fn :: Function) :: Tuple{Float64, Vector{Float64}, Int, Int}
        n = length(x0)
        xbefore = copy(x0)
        xnew = Vector{Float64}(undef, n)
        delta = Vector{Float64}(undef, n)
        @inbounds for i in 1:n
            delta[i] = abs(xbefore[i] * RHO_BEGIN) > 0 ? abs(xbefore[i] * RHO_BEGIN) : RHO_BEGIN
        end
        steplength = RHO_BEGIN
        fbefore = obj_fn(xbefore)
        iters = 0
        funevals = 1
        while steplength > EPSMIN && iters < MAX_ITER
            iters += 1
            copyto!(xnew, xbefore)
            fnew, evals = exploratory_move!(xnew, delta, fbefore, obj_fn)
            funevals += evals
            discard = true
            while fnew < fbefore && discard
                @inbounds for i in 1:n
                    delta[i] = xnew[i] <= xbefore[i] ? -abs(delta[i]) : abs(delta[i])
                    tmp = xbefore[i]
                    xbefore[i] = xnew[i]
                    xnew[i] = 2 * xnew[i] - tmp
                end
                fbefore = fnew
                fnew, evals = exploratory_move!(xnew, delta, fbefore, obj_fn)
                funevals += evals
                discard = false
                @inbounds for i in 1:n
                    if abs(xnew[i] - xbefore[i]) > 0.5 * abs(delta[i])
                        discard = true
                        break
                    end
                end
            end
            if steplength >= EPSMIN && fnew >= fbefore
                steplength *= RHO_BEGIN
                @inbounds for i in 1:n
                    delta[i] *= RHO_BEGIN
                end
            end
        end
        final_min = obj_fn(xbefore)
        funevals += 1
        return final_min, xbefore, iters, funevals
    end

    function _work(task_id :: Int, nvars :: Int, ntrials_chunk :: Int, seed :: Int = 0) :: Tuple{Float64, Vector{Float64}, Int, Int, Int}
        rng = MersenneTwister(seed + task_id * 10000)
        best_fx = Inf
        best_x = zeros(nvars)
        iters = 0
        total_evals = 0
        best_trial = 0
        for trial in 1:ntrials_chunk
            x0 = rand(rng, Uniform(LOW, HIGH), nvars)
            f, x, iters_trial, evals = _hj_trial(x0, rosenbrock)
            total_evals += evals
            if f < best_fx
                best_fx = f
                best_x = x
                iters = iters_trial
                best_trial = task_id * ntrials_chunk + trial
            end
        end
        return best_fx, best_x, iters, best_trial, total_evals
    end
end

function hooke_jeeves_distributed()
    nvars = NVARS
    ntasks = NTASKS
    ntrials = NTRIALS
    base, remainder = divrem(ntrials, ntasks)
    chunk_sizes = fill(base, ntasks)
    chunk_sizes[end] += remainder
    _seed = 69
    args = [(i, nvars, chunk_sizes[i], _seed) for i in 1:ntasks]
    println("Running with $(nworkers()) worker processes and $(Threads.nthreads()) threads per process")
    t0 = time_ns() * 1e-9
    futures = [@spawnat :any _work(a...) for a in args]
    results = fetch.(futures)
    elapsed = time_ns() * 1e-9 - t0
    best_fx = Inf
    best_x = zeros(nvars)
    best_iters = 0
    best_trial = 0
    total_evals = 0
    for res in results
        f, x, iters_trial, trial, evals = res
        total_evals += evals
        if f < best_fx
            best_fx = f
            best_x = x
            best_iters = iters_trial
            best_trial = trial
        end
    end
    @printf("total time: %.3f secs\n", elapsed)
    @printf("total trials: %d\n", ntrials)
    @printf("total evals: %d\n", total_evals)
    @printf("best f(x): %.6e\n", best_fx)
    @printf("best x[1:5]: %s\n", string(best_x[1:5]))
    @printf("best result at trial %d used %d iterations\n", best_trial, best_iters)
end

hooke_jeeves_distributed()