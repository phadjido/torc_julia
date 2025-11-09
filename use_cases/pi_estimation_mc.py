import random
from time import perf_counter as time
import torcpy as torc

INERVALS = 50000
NUM_TASKS = 500

def _mc_pi(trials: int) -> int:
    inside = 0
    for _ in range(trials):
        x = random.random()
        y = random.random()
        if x * x + y * y <= 1.0:
            inside += 1
    return inside

def main():
    total_trials = INERVALS ** 2
    trials_per_task = total_trials // NUM_TASKS

    start_time = time()
    tasks = [torc.submit(_mc_pi, trials_per_task) for _ in range(NUM_TASKS)]
    torc.wait()
    end_time = time()
    
    results = [t.result() for t in tasks]

    total_inside = sum(results)
    pi_estimate = 4.0 * total_inside / total_trials

    print(f"estimated π ≈ {pi_estimate:.6f}")
    print(f"total time: {end_time - start_time:.4f} secs")

if __name__ == "__main__":
    torc.start(main)