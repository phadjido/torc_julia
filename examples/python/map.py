import torcpy as torc
from time import perf_counter as time


def _add(xy):
    x, y = xy
    return x + y

a = list(range(1, 100_001))
b = list(range(100_000, 0, -1))

def main():
    t0 = time()
    results = torc.map(_add, zip(a, b), chunksize = 500)
    print(f"Total time: {time() - t0:.3f} seconds")
    print("first 10 res elems:", results[:10])

if __name__ == "__main__":
    torc.start(main)
