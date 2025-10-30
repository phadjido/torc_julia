import torcpy as torc
from time import perf_counter as time
import math

def g(x):
    s = 0.0
    for i in range(1, 10_000):  
        s += math.sin(x * i) * math.cos(2 * i)  
    return s

data = list(range(1, 10_000))

def main():
    t0 = time()
    _ = torc.map(g, data)
    print(f"Total time: {time() - t0:.3f} seconds")

if __name__ == "__main__":
    torc.start(main)
