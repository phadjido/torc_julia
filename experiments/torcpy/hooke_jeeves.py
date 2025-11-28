import numpy as np
import torcpy as torc
import time

RHO_BEGIN = 0.9
EPSMIN = 1e-6
MAX_ITER = 5000
LOW = -5.0
HIGH = 5.0

NVARS = 8
NTRIALS = 2000
NTASKS = 50

def rosenbrock(x):
    return np.sum(100.0 * (x[1:] - x[:-1]**2)**2 + (1.0 - x[:-1])**2)

def exploratory_move(x, delta, fbefore, obj_fn):
    fmin = fbefore
    funevals = 0
    n = len(x)  
    for i in range(n):
        orig = x[i]
        x[i] = orig + delta[i]
        fplus = obj_fn(x)
        funevals += 1

        if fplus < fmin:
            fmin = fplus
        else:
            delta[i] = -delta[i]
            x[i] = orig + delta[i]
            fminus = obj_fn(x)
            funevals += 1
            if fminus < fmin:
                fmin = fminus
            else:
                x[i] = orig
    return x, fmin, funevals

def _hj_trial(x0, obj_fn):
    xbefore = x0.copy()
    n = len(xbefore)
    delta = np.abs(xbefore * RHO_BEGIN)
    delta[delta == 0] = RHO_BEGIN
    steplength = RHO_BEGIN
    fbefore = obj_fn(xbefore)
    iters = 0
    funevals = 1

    while steplength > EPSMIN and iters < MAX_ITER:
        iters += 1
        xnew = xbefore.copy()
        xnew, fnew, evals = exploratory_move(xnew, delta.copy(), fbefore, obj_fn)
        funevals += evals

        discard = True
        while fnew < fbefore and discard:
            for i in range(n):
                delta[i] = -abs(delta[i]) if xnew[i] <= xbefore[i] else abs(delta[i])
                tmp = xbefore[i]
                xbefore[i] = xnew[i]
                xnew[i] = 2 * xnew[i] - tmp

            fbefore = fnew
            xnew, fnew, evals = exploratory_move(xnew, delta.copy(), fbefore, obj_fn)
            funevals += evals
            discard = any(abs(xnew[i] - xbefore[i]) > 0.5 * abs(delta[i]) for i in range(n))

        if steplength >= EPSMIN and fnew >= fbefore:
            steplength *= RHO_BEGIN
            delta *= RHO_BEGIN

    return fbefore, xbefore, iters, funevals

def _work(task_id, nvars, ntrials_chunk, seed = 0):
    rng = np.random.default_rng(seed + task_id * 10000)
    best_fx = np.inf
    best_x = np.zeros(nvars)
    best_iters = 0
    best_trial = 0
    total_evals = 0

    for trial in range(1, ntrials_chunk + 1):
        x0 = rng.uniform(LOW, HIGH, size=nvars)
        f, x, iters, evals = _hj_trial(x0, rosenbrock)
        total_evals += evals
        if f < best_fx:
            best_fx, best_x, best_iters = f, x, iters
            best_trial = task_id * ntrials_chunk + trial

    print(f"[Task {task_id}] Done. Best f = {best_fx:.6e}")
    return best_fx, best_x, best_iters, best_trial, total_evals

def hooke_jeeves():
    nvars = NVARS
    ntrials = NTRIALS
    ntasks = NTASKS
    base, remainder = divmod(ntrials, ntasks)
    chunk_sizes = [base + (1 if i < remainder else 0) for i in range(ntasks)]

    _seed = 69

    t0 = time.time()

    tasks = [torc.submit(_work, tid, nvars, chunk, _seed) 
             for tid, chunk in enumerate(chunk_sizes)]
    torc.wait()

    elapsed = time.time() - t0
    
    results = [t.result() for t in tasks]

    best_fx = np.inf
    best_x = np.zeros(nvars)
    best_iters = 0
    best_trial = 0
    total_evals = 0

    for f, x, iters, trial, evals in results:
        total_evals += evals
        if f < best_fx:
            best_fx, best_x, best_iters, best_trial = f, x, iters, trial

    print(f"\ntotal time: {elapsed:.3f} secs")
    print(f"total trials: {ntrials}")
    print(f"total evals: {total_evals}")
    print(f"best f(x): {best_fx:.6e}")
    print(f"best x[:5]: {best_x[:5]}")
    print(f"best result at trial {best_trial} used {best_iters} iterations")


if __name__ == "__main__":
    torc.start(hooke_jeeves)