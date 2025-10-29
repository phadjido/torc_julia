import random
from time import perf_counter as time
import torcpy as torc

def montecarlo_pi_part(trials: int) -> int:
    inside = 0
    for _ in range(trials):
        x = random.random()
        y = random.random()
        if x * x + y * y <= 1.0:
            inside += 1
    return inside

def main():
    total_trials = 300_000_000
    num_tasks = 500
    trials_per_task = total_trials // num_tasks

    start_time = time()
    tasks = [torc.submit(montecarlo_pi_part, trials_per_task) for _ in range(num_tasks)]
    torc.wait()
    results = [t.result() for t in tasks]

    total_inside = sum(results)
    pi_estimate = 4.0 * total_inside / total_trials

    end_time = time()

    print(f"Estimated π ≈ {pi_estimate:.6f}")
    print(f"Total time: {end_time - start_time:.4f} seconds")

if __name__ == "__main__":
    torc.start(main)
